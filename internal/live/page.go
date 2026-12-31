// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package live

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/base64"
	"fmt"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader/listing"
)

// Page answers source.Source.Page.
func (s *Source) Page(ctx context.Context, req listing.PageRequest) (listing.Page, error) {
	if err := s.checkPage(req); err != nil {
		return listing.Page{}, err
	}
	bind := binding(s.store.Location(), req.Prefix)
	cur, err := decodeToken(req.Prefix, bind, req.Token)
	if err != nil {
		return listing.Page{}, err
	}

	started := time.Now()
	lvl, err := s.store.List(ctx, req.Prefix, cur.store, max(req.Limit, minAsk))
	finished := time.Now()
	if err != nil {
		return listing.Page{}, failure(ctx, err)
	}

	page, next, err := s.level(req.Prefix, cur, lvl, req.Limit)
	if err != nil {
		return listing.Page{}, objfile.RedactError(err) // it quotes the store's keys
	}
	if next != nil {
		page.Next = encodeToken(bind, *next)
	}
	page.Evidence = evidence(started, finished, true)
	return page, nil
}

// checkPage refuses a request of the wrong form, before any request.
func (s *Source) checkPage(req listing.PageRequest) error {
	if err := s.checkName("prefix", req.Prefix); err != nil {
		return err
	}
	if req.Limit < 1 {
		return invalid("a page's Limit is positive")
	}
	if req.Token != "" && len(req.After) > 0 {
		return invalid("a page continues from a Token or an After, not both")
	}
	if len(req.After) > 0 {
		return fmt.Errorf("%w: a live source continues a page from its Token, not from After", listing.ErrUnsupported)
	}
	return nil
}

// minAsk is the fewest children a page asks the store for. At max-keys 1
// S3-compatible stores end a delimited listing early, marked final, while
// entries follow: Tigris answers a folder with its marker alone, MinIO a
// top level with one folder and then an empty page (measured 2026-11-29),
// Backblaze B2 a folder's marker and then an empty page (2026-12-23). Each
// answers two whole. A page of Limit 1 so gets up to two children, and
// returns the first (level, cursor.repeats).
const minAsk = 2

// level checks one answer of the store against the level of prefix at cur,
// and makes it a page of at most limit children: the entries and common
// prefixes merged in byte order, and the entry at exactly prefix as Self,
// which a store may add beyond them. Every key must sort after the level's
// last key so far; with cur.repeats the keys up to it may come again, and
// are left out. It returns the page and where the level goes on (nil where
// it ends):
//   - an answer of more children than limit, as minAsk asks for, is cut
//     after the limit-th, and the next page sends the same store token
//     again: its keys up to the page's last repeat;
//   - an answer with cur.repeats that held nothing past the last key goes
//     on from the store's next token, which may still hold such keys: they
//     repeat (a store may answer a page empty and go on);
//   - any other truncated answer goes on from the store's next token.
func (s *Source) level(prefix []byte, cur cursor, lvl *Level, limit int) (listing.Page, *cursor, error) {
	var page listing.Page
	last := cur.last
	var given []byte // the keys up to it were returned already
	if cur.repeats {
		given, last = cur.last, nil
	}
	children, past := 0, false
	objects, prefixes := lvl.Objects, lvl.Prefixes
	// Keys must come in byte order; common prefixes need not. S3 promises
	// no order for them, and Backblaze B2 sorts a page's by their
	// URL-encoded text under encoding-type=url. A repeated prefix is still
	// refused below.
	if !slices.IsSortedFunc(prefixes, bytes.Compare) {
		prefixes = slices.SortedFunc(slices.Values(prefixes), bytes.Compare)
	}
	page.Entries = make([]listing.Entry, 0, len(objects)+len(prefixes))
	for len(objects) > 0 || len(prefixes) > 0 {
		var e listing.Entry
		if len(prefixes) == 0 || len(objects) > 0 && bytes.Compare(objects[0].Key, prefixes[0]) < 0 {
			e, objects = objects[0], objects[1:]
		} else {
			e, prefixes = listing.Entry{Key: prefixes[0], Kind: listing.KindPrefix}, prefixes[1:]
		}
		if err := s.checkEntry(prefix, last, e); err != nil {
			return listing.Page{}, nil, err
		}
		last = e.Key
		self := len(e.Key) == len(prefix)
		if !self {
			children++
		}
		switch {
		case given != nil && bytes.Compare(e.Key, given) <= 0:
		case self:
			past = true
			page.Self = &e
		default:
			page.Entries, past = append(page.Entries, e), true
		}
	}
	if asked := max(limit, minAsk); children > asked {
		return listing.Page{}, nil, badPage("%d children, %d asked for", children, asked)
	}
	if len(page.Entries) > limit {
		page.Entries = page.Entries[:limit]
		return page, &cursor{last: page.Entries[limit-1].Key, store: cur.store, repeats: true}, nil
	}
	if !lvl.Truncated {
		return page, nil, nil
	}
	if err := checkContinuation(cur.store, lvl.Next); err != nil {
		return listing.Page{}, nil, err
	}
	if given != nil && !past {
		return page, &cursor{last: given, store: lvl.Next, repeats: true}, nil
	}
	return page, &cursor{last: last, store: lvl.Next}, nil
}

// checkEntry refuses an entry that is not one child of prefix, or the
// entry at exactly it, sorting after last (nil before any key). A child
// directory or common prefix is one name and a "/", any other child one
// name.
func (s *Source) checkEntry(prefix, last []byte, e listing.Entry) error {
	k := e.Key
	if !bytes.HasPrefix(k, prefix) {
		return badPage("a key outside the prefix: %q", k)
	}
	rest := k[len(prefix):]
	dir := e.Kind == listing.KindPrefix || e.Kind == listing.KindDir
	self := len(rest) == 0 && e.Kind != listing.KindPrefix
	switch {
	case bytes.IndexByte(k, 0) >= 0:
		return badPage("a key holding a NUL byte: %q", k)
	case s.utf8Keys && !utf8.Valid(k):
		return badPage("a key that is not UTF-8: %q", k)
	case len(k) == 0:
		return badPage("an empty key")
	case dir && !self && (len(rest) == 0 || rest[len(rest)-1] != '/' || bytes.IndexByte(rest[:len(rest)-1], '/') >= 0):
		return badPage("a directory or common prefix that is not one child of the prefix: %q", k)
	case !dir && bytes.IndexByte(rest, '/') >= 0:
		return badPage("an entry below a child of the prefix: %q", k)
	case last != nil && bytes.Compare(k, last) <= 0:
		return badPage("a key that does not sort after the one before it: %q after %q", k, last)
	}
	return nil
}

// checkContinuation refuses a truncated answer's continuation token that
// is missing, or that repeats sent, the one it answered.
func checkContinuation(sent, next string) error {
	switch {
	case next == "":
		return badPage("a truncated answer without a continuation token")
	case next == sent:
		return badPage("a continuation token that repeats the one sent")
	}
	return nil
}

func badPage(format string, args ...any) error {
	return fmt.Errorf("%w: %s", listing.ErrInvalidPage, fmt.Sprintf(format, args...))
}

// tokenVersion begins every page token: "live1.", the base64url of the
// binding, then of the level's last key and of the store's continuation
// token, each after a ".", and ".repeats" when the store's next answer may
// repeat keys up to the last (cursor.repeats). A token of another version
// is refused.
const tokenVersion = "live1"

// tokenRepeats ends the token of a cursor with repeats.
const tokenRepeats = "repeats"

// cursor is where a level goes on: after its last key so far (nil before
// any), from the store's continuation token ("" at the start). A store
// token resumes after the last key, so an answer to it holding a key at or
// before last is ErrInvalidPage: a store that resumes early is refused, not
// trusted to resume right elsewhere. repeats is the one exception: the
// answer to store may hold keys up to last, which an earlier page
// returned, and they are left out. It is set when a page cut the store's
// answer and store is the token that answer came from (Source.level), and
// kept while the answers that follow hold nothing past last.
type cursor struct {
	last    []byte
	store   string
	repeats bool
}

// binding ties a token to one location and one prefix. Limit may change
// from page to page. Tokens are not signed: the binding detects a token
// used with another source or prefix, not a forged one.
func binding(location string, prefix []byte) string {
	h := sha256.New()
	h.Write([]byte("swath live page token\x00"))
	h.Write([]byte(location))
	h.Write([]byte{0})
	h.Write(prefix)
	return base64.RawURLEncoding.EncodeToString(h.Sum(nil)[:16])
}

func encodeToken(bind string, c cursor) string {
	enc := base64.RawURLEncoding
	parts := []string{tokenVersion, bind, enc.EncodeToString(c.last), enc.EncodeToString([]byte(c.store))}
	if c.repeats {
		parts = append(parts, tokenRepeats)
	}
	return strings.Join(parts, ".")
}

// decodeToken returns where the token of prefix's level, bound as bind,
// goes on: the start for the empty token. A token of another version or
// binding, or whose last key is not in the level, is ErrInvalidToken, as
// is one that carries no continuation token of the store, unless its keys
// up to its last may repeat (cursor.repeats): a page that cut the level's
// first answer sends the level's start, "", again. A token with repeats
// carries a last key.
func decodeToken(prefix []byte, bind, token string) (cursor, error) {
	if token == "" {
		return cursor{}, nil
	}
	parts := strings.Split(token, ".")
	repeats := len(parts) == 5 && parts[4] == tokenRepeats
	if len(parts) != 4 && !repeats || parts[0] != tokenVersion {
		return cursor{}, badToken("not a token of this version")
	}
	if parts[1] != bind {
		return cursor{}, badToken("issued for another source or prefix")
	}
	last, lerr := base64.RawURLEncoding.DecodeString(parts[2])
	store, serr := base64.RawURLEncoding.DecodeString(parts[3])
	switch {
	case lerr != nil || serr != nil:
		return cursor{}, badToken("it does not decode")
	case repeats && len(last) == 0:
		return cursor{}, badToken("it lets keys repeat up to no key")
	case len(store) == 0 && !repeats:
		return cursor{}, badToken("it carries no continuation token")
	case len(last) > 0 && !bytes.HasPrefix(last, prefix):
		return cursor{}, badToken("its last key is outside the prefix")
	}
	c := cursor{store: string(store), repeats: repeats}
	if len(last) > 0 {
		c.last = last
	}
	return c, nil
}

func badToken(reason string) error {
	return fmt.Errorf("%w: %s", listing.ErrInvalidToken, reason)
}
