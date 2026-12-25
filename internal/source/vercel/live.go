// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package vercel

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/tree"
	"github.com/varveio/swath/internal/source/vercel/client"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// Live is a store opened for one-level listings, lookups and walks
// (OpenLive): the built client, with its token and admission, and no
// folder walk. It is a live.Store, safe for concurrent use.
//
// Its pages are in byte order. Vercel documents no order for a folded
// listing, and the folder walk sorts each folder whole rather than rely on
// one, so a level is not trusted to come in byte order either. A level
// that one answer holds whole (at most client.MaxPageSize entries) is
// sorted, and each later page of it reads it whole again. A level longer
// than one answer is served in Vercel's order and checked: once it shows a
// key before the one served ahead of it, it is listing.ErrUnsupported,
// since sorting each answer cannot make byte order across answers. Every
// request asks for client.MaxPageSize entries, the command's default, so
// a cursor is sent again only with the limit it was issued for.
type Live struct {
	store    string
	client   *client.Client
	location string
	// folderBytes and stagingBytes bound each walk's folders (Options).
	folderBytes, stagingBytes int64
}

var (
	_ live.Store  = (*Live)(nil)
	_ live.Lister = (*Live)(nil)
)

// OpenLive builds the client of store (store_ID) as Open does, the token
// checked first, and lists nothing. It reads opt's token or its variable, timeout, trust,
// admission, HTTPClient and Workers (the client's pool), and its folder
// bounds for each walk; not a supplied Client or its page size. Its errors match a class of
// package listing (objhttp.ListingClass): a store ID of the wrong form is
// ErrInvalidRequest, a token that is missing, malformed or another
// store's ErrAuth.
func OpenLive(ctx context.Context, store string, opt Options) (*Live, error) {
	if s, _, err := ParseURL(rootScheme + store); err != nil || s != store {
		return nil, fmt.Errorf("%w: a Vercel Blob store ID is store_ followed by letters and digits", listing.ErrInvalidRequest)
	}
	opt.Client = nil
	c, _, err := connect(store, opt)
	if err != nil {
		return nil, failure(ctx, err)
	}
	// The endpoint is fixed: the store alone decides what a token reaches.
	return &Live{store: store, client: c, location: strings.Join([]string{"vercel", store, client.Endpoint}, "\x00"),
		folderBytes: opt.FolderBytes, stagingBytes: opt.StagingBytes}, nil
}

// OpenListing opens the lister's listing of the store's current blobs
// under prefix (live.Lister): Open's folder walk, over the source's
// client. A Vercel listing collects no optional column. A page whose
// client retries are exhausted fails the listing.
func (l *Live) OpenListing(ctx context.Context, prefix string, workers int, as reader.Metadata) (bind.Listing, error) {
	columns, err := live.ObjectsOf(as, Schema.ID, "vercel", rootScheme+l.store, l.store)
	if err != nil {
		return nil, err
	}
	if err := source.Collect(columns); err != nil {
		return nil, fmt.Errorf("%w: %w", live.ErrNotAsListed, err)
	}
	if workers == 0 {
		workers = DefaultWorkers()
	}

	o, err := Open(ctx, rootScheme+l.store+"/"+prefix, Options{Workers: workers, Client: l.client, FailExhausted: true,
		FolderBytes: l.folderBytes, StagingBytes: l.stagingBytes})
	if err != nil {
		return nil, failure(ctx, err)
	}
	return bind.Erase(o.Bound(), bind.Typed[Object]{Entries: entries, Report: o.Report, Workers: workers}), nil
}

// Location identifies the store (live.Store).
func (l *Live) Location() string { return l.location }

// cursor is where a level goes on, as a live page token's store token
// carries it.
type cursor struct {
	form byte
	// from is the Vercel cursor of the answer to read: "" for the
	// level's first, and for a sorted level's.
	from string
	// last is the level's last key so far, nil before any.
	last []byte
}

// The cursor's forms. A sorted level is read whole again; a level in
// Vercel's order goes on at the answer after the one served (next), or
// reads that one again past its keys already served, through last
// (again).
const (
	sortedCursor = 's'
	nextCursor   = 'n'
	againCursor  = 'a'
)

// encode is the cursor as a store token: its fields joined by NUL, which
// no key holds, the last key last.
func (c cursor) encode() (string, error) {
	if strings.Contains(c.from, "\x00") {
		return "", fmt.Errorf("%w: a Vercel Blob cursor holding a NUL byte", listing.ErrInvalidPage)
	}
	return string(c.form) + "\x00" + c.from + "\x00" + string(c.last), nil
}

// decodeCursor reads a store token; "" is the level's start.
func decodeCursor(token string) (cursor, error) {
	if token == "" {
		return cursor{}, nil
	}
	f := strings.SplitN(token, "\x00", 3)
	if len(f) != 3 || len(f[0]) != 1 {
		return cursor{}, errCursor
	}
	c := cursor{form: f[0][0], from: f[1], last: []byte(f[2])}
	switch {
	case c.form == sortedCursor && c.from == "",
		c.form == nextCursor && c.from != "",
		c.form == againCursor:
	default:
		return cursor{}, errCursor
	}
	if len(c.last) == 0 {
		c.last = nil
	}
	return c, nil
}

var errCursor = fmt.Errorf("%w: not a Vercel Blob cursor", listing.ErrInvalidToken)

// List makes one folded list request of prefix, the client's retries
// included, and serves at most max entries of the level after the cursor
// in token, in byte order (live.Store; Live says how).
func (l *Live) List(ctx context.Context, prefix []byte, token string, max int) (*live.Level, error) {
	cur, err := decodeCursor(token)
	if err != nil {
		return nil, err
	}

	out, err := l.client.List(ctx, client.ListInput{Prefix: string(prefix), Cursor: cur.from, Limit: client.MaxPageSize})
	if err != nil {
		return nil, failure(ctx, err)
	}
	children := levelEntries(&out)

	switch {
	case (token == "" || cur.form == sortedCursor) && out.NextCursor == "":
		return serveSorted(children, cur.last, max)
	case cur.form == sortedCursor:
		return nil, source.Because(listing.ErrUnorderedLevel, fmt.Errorf("%w: Vercel Blob store: the level of %q, which was sorted, no longer fits one answer of %d entries",
			listing.ErrUnsupported, prefix, client.MaxPageSize))
	}
	// An answer lists its blobs and its folders apart: each must ascend,
	// and the two are merged in byte order before the chain is checked.
	descent := firstDescent(children[:len(out.Blobs)])
	if descent == nil {
		descent = firstDescent(children[len(out.Blobs):])
	}
	if descent != nil {
		return nil, unordered(prefix, descent[1], descent[0])
	}
	slices.SortStableFunc(children, func(a, b listing.Entry) int { return bytes.Compare(a.Key, b.Key) })
	return serveChain(prefix, cur, out.NextCursor, children, max)
}

// firstDescent is the first two neighboring entries whose keys descend,
// or nil. A key listed twice is no descent: serveChain refuses it.
func firstDescent(entries []listing.Entry) [][]byte {
	for i := 1; i < len(entries); i++ {
		if bytes.Compare(entries[i-1].Key, entries[i].Key) > 0 {
			return [][]byte{entries[i-1].Key, entries[i].Key}
		}
	}
	return nil
}

// unordered refuses a level longer than one answer whose order is not
// byte order: key came after prev.
func unordered(prefix, key, prev []byte) error {
	return source.Because(listing.ErrUnorderedLevel, fmt.Errorf("%w: Vercel Blob lists the level of %q in an order that is not byte order (%q after %q), "+
		"and it is longer than one answer of %d entries, which could be sorted", listing.ErrUnsupported, prefix, key, prev, client.MaxPageSize))
}

// levelEntries are one answer's blobs as objects, then its folders as
// common prefixes, each in the answer's order.
func levelEntries(out *client.ListOutput) []listing.Entry {
	rows := make([]schema.Row[Object], len(out.Blobs))
	for i := range out.Blobs {
		rows[i] = row(&out.Blobs[i])
	}
	children := entries(rows)
	for _, f := range out.Folders {
		children = append(children, listing.Entry{Key: []byte(f), Kind: listing.KindPrefix})
	}
	return children
}

// serveSorted serves a whole level, children in any order: sorted, then
// at most max entries after last. A key listed twice is ErrInvalidPage. A
// level that goes on carries a sorted cursor.
func serveSorted(children []listing.Entry, last []byte, max int) (*live.Level, error) {
	slices.SortFunc(children, func(a, b listing.Entry) int { return bytes.Compare(a.Key, b.Key) })
	for i := 1; i < len(children); i++ {
		if bytes.Equal(children[i-1].Key, children[i].Key) {
			return nil, twice(children[i].Key)
		}
	}
	if last != nil {
		at, found := slices.BinarySearchFunc(children, last, func(e listing.Entry, k []byte) int { return bytes.Compare(e.Key, k) })
		if found {
			at++
		}
		children = children[at:]
	}

	n := min(len(children), max)
	lvl := split(children[:n])
	if n < len(children) {
		lvl.Truncated = true
		lvl.Next, _ = cursor{form: sortedCursor, last: children[n-1].Key}.encode() // a sorted cursor always encodes
	}
	return lvl, nil
}

// serveChain serves at most max entries of one answer of a level in
// Vercel's order, read from cur.from and going on at next: children, the
// answer's blobs and folders merged in byte order, must all sort, for an
// answer after the one served last (nextCursor), after cur.last. A next
// cursor equal to the one sent is ErrInvalidPage: the level would not
// end. An answer read again
// (againCursor) leaves out its keys through cur.last, which were served.
// A key before the one ahead of it shows the level's order is not byte
// order, too late to sort: listing.ErrUnsupported. A key listed twice is
// ErrInvalidPage. The level goes on from next once the answer is served
// whole, else from this answer again.
func serveChain(prefix []byte, cur cursor, next string, children []listing.Entry, max int) (*live.Level, error) {
	if next != "" && next == cur.from {
		return nil, fmt.Errorf("%w: Vercel Blob returned the continuation cursor it was sent", listing.ErrInvalidPage)
	}
	prev := cur.last
	if cur.form != nextCursor {
		prev = nil
	}
	for _, e := range children {
		switch c := bytes.Compare(e.Key, prev); {
		case prev == nil:
		case c == 0:
			return nil, twice(e.Key)
		case c < 0:
			return nil, unordered(prefix, e.Key, prev)
		}
		prev = e.Key
	}
	if cur.form == againCursor {
		at := 0
		for at < len(children) && bytes.Compare(children[at].Key, cur.last) <= 0 {
			at++
		}
		children = children[at:]
	}

	n := min(len(children), max)
	lvl := split(children[:n])
	c := cursor{form: nextCursor, from: next, last: cur.last}
	if n > 0 {
		c.last = children[n-1].Key
	}
	if n < len(children) {
		c.form, c.from = againCursor, cur.from
	}
	if c.form == againCursor || next != "" {
		tok, err := c.encode()
		if err != nil {
			return nil, err
		}
		lvl.Truncated, lvl.Next = true, tok
	}
	return lvl, nil
}

func twice(key []byte) error {
	return fmt.Errorf("%w: Vercel Blob lists %q twice in one level", listing.ErrInvalidPage, key)
}

// split is entries, in byte order, as a level: its objects and its
// common prefixes.
func split(entries []listing.Entry) *live.Level {
	lvl := &live.Level{}
	for _, e := range entries {
		if e.Kind == listing.KindPrefix {
			lvl.Prefixes = append(lvl.Prefixes, e.Key)
			continue
		}
		lvl.Objects = append(lvl.Objects, e)
	}
	return lvl
}

// Lookup lists the folded level of key as the prefix, answer by answer,
// until a blob whose pathname is exactly key (live.Store): present with
// what the listing says of it, absent once the level ends without one.
// A folder of that name ("key/") is not the key. Vercel reads a blob's
// metadata by its URL, not by its pathname, so a lookup is a listing; and
// as no order is assumed, a key that begins many siblings' names ("a"
// beside "a0", "a1", ...) reads every answer of them before it is absent.
// A failed request leaves the key unknown with its class: a refused token
// is ErrAuth, a missing store ErrNotFound, an answer that breaks the
// contract (a cursor sent twice among them) ErrInvalidPage.
func (l *Live) Lookup(ctx context.Context, key []byte) (listing.LookupResult, error) {
	sent := map[string]bool{"": true}
	from := ""
	for {
		out, err := l.client.List(ctx, client.ListInput{Prefix: string(key), Cursor: from, Limit: client.MaxPageSize})
		if err != nil {
			if ctx.Err() != nil {
				return listing.LookupResult{}, ctx.Err()
			}
			return unknown(objhttp.Classed(err)), nil
		}
		for i := range out.Blobs {
			if out.Blobs[i].Pathname == string(key) {
				r := row(&out.Blobs[i])
				e := entries([]schema.Row[Object]{r})[0]
				e.Key = bytes.Clone(key)
				return listing.LookupResult{State: listing.LookupPresent, Entry: &e}, nil
			}
		}
		if out.NextCursor == "" {
			return listing.LookupResult{State: listing.LookupAbsent}, nil
		}
		if sent[out.NextCursor] {
			return unknown(fmt.Errorf("%w: Vercel Blob returned a continuation cursor twice", listing.ErrInvalidPage)), nil
		}
		from = out.NextCursor
		sent[from] = true
	}
}

func unknown(reason error) listing.LookupResult {
	return listing.LookupResult{State: listing.LookupUnknown, Reason: reason}
}

// failure is a failed call's error: ctx's own once it has ended, else err
// in its class. A folder over the walk's staging bounds is a scope the
// source cannot list: listing.ErrUnsupported.
func failure(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	if _, ok := errors.AsType[*tree.FolderLimitError](err); ok {
		return fmt.Errorf("%w: %w", listing.ErrUnsupported, err)
	}
	return objhttp.Classed(err)
}

// Close closes the client's idle connections (live.Store).
func (l *Live) Close() error {
	l.client.CloseIdleConnections()
	return nil
}
