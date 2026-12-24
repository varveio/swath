// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"bytes"
	"context"
	"fmt"
	"slices"
	"strings"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/reader/listing"
)

// listSorted is List on a store whose listing is not in byte order
// (Cloudflare R2: Live.r2): one ListObjectsV2 with the delimiter "/", the
// client's retries included, serving at most max entries of the level
// after the cursor in token, in byte order. A level that one answer of
// maxListKeys holds whole is sorted, and each of its pages asks for it
// whole again. A level longer than one answer is paged in the store's
// order, by continuation tokens only, and refused (listing.ErrUnsupported)
// once it shows an order that is not byte order: an answer whose objects,
// or whose common prefixes, do not ascend, or that holds a key before the
// level's last so far. Its pages are then in byte order, or not served.
func (l *Live) listSorted(ctx context.Context, prefix []byte, token string, max int) (*live.Level, error) {
	cur, err := decodeLevelCursor(token)
	if err != nil {
		return nil, err
	}

	in := &client.ListInput{Bucket: l.bucket, Prefix: string(prefix), Delimiter: "/", ContinuationToken: cur.token, MaxKeys: maxListKeys}
	out, err := l.client.ListObjectsV2(ctx, in)
	if err != nil {
		return nil, failure(ctx, err)
	}
	textToken(out) // the key a text token stands for (tokencheck.go)

	entries := make([]listing.Entry, 0, len(out.Contents)+len(out.CommonPrefixes))
	for i := range out.Contents {
		entries = append(entries, listed(&out.Contents[i]))
	}
	for _, p := range out.CommonPrefixes {
		entries = append(entries, listing.Entry{Key: []byte(p), Kind: listing.KindPrefix})
	}
	// descent is a pair of the answer's objects, or of its common
	// prefixes, that descend, before the answer is sorted.
	descent := firstDescent(entries[:len(out.Contents)])
	if descent == nil {
		descent = firstDescent(entries[len(out.Contents):])
	}
	slices.SortStableFunc(entries, func(a, b listing.Entry) int { return bytes.Compare(a.Key, b.Key) })

	switch whole := cur.token == "" && !cur.repeat && !out.IsTruncated; {
	case whole:
		return serveSorted(entries, cur.last, max)
	case cur.sorted:
		return nil, source.Because(listing.ErrUnorderedLevel, fmt.Errorf("%w: S3 bucket %q: the level of %q, which the store does not list in byte order, no longer fits one answer of %d entries",
			listing.ErrUnsupported, l.bucket, prefix, maxListKeys))
	case descent != nil:
		return nil, l.unordered(prefix, descent[1], descent[0])
	}
	return l.serveChain(prefix, in, out, entries, cur, max)
}

// serveChain serves at most max of entries, one answer of a chain in the
// store's order (sorted, its objects and its common prefixes each found
// ascending), asked as in, after cur.last: they must all sort after it.
// An answer asked again (cur.repeat) leaves out its keys up to cur.last,
// which a page served before. A key equal to cur.last in an answer not
// asked again is served again, which the source's page check refuses
// (listing.ErrInvalidPage). The level goes on from the answer's next token
// once the answer is served whole, else from the same answer asked again.
func (l *Live) serveChain(prefix []byte, in *client.ListInput, out *client.Page, entries []listing.Entry, cur levelCursor, max int) (*live.Level, error) {
	kept := entries
	switch {
	case cur.last == nil:
	case cur.repeat:
		at, found := slices.BinarySearchFunc(entries, cur.last, func(e listing.Entry, k []byte) int { return bytes.Compare(e.Key, k) })
		if found {
			at++
		}
		kept = entries[at:]
	case len(entries) > 0 && bytes.Compare(entries[0].Key, cur.last) < 0:
		return nil, l.unordered(prefix, entries[0].Key, cur.last)
	}
	if out.IsTruncated && (out.NextContinuationToken == "" || out.NextContinuationToken == in.ContinuationToken) {
		return nil, fmt.Errorf("%w: a truncated answer without a continuation token, or with the one sent", listing.ErrInvalidPage)
	}

	n := min(len(kept), max)
	lvl := split(kept[:n])
	next := levelCursor{last: cur.last}
	if n > 0 {
		next.last = kept[n-1].Key
	}
	switch {
	case n < len(kept):
		next.token, next.repeat = in.ContinuationToken, true
	case out.IsTruncated:
		next.token = out.NextContinuationToken
	default:
		return lvl, nil
	}
	tok, err := next.encode()
	if err != nil {
		return nil, err
	}
	lvl.Truncated, lvl.Next = true, tok
	return lvl, nil
}

// unordered refuses a level longer than one answer whose order is not
// byte order: key came after prev.
func (l *Live) unordered(prefix, key, prev []byte) error {
	return source.Because(listing.ErrUnorderedLevel, fmt.Errorf("%w: S3 bucket %q lists the level of %q in an order that is not byte order (%q after %q), "+
		"and it is longer than one answer of %d entries, which could be sorted", listing.ErrUnsupported, l.bucket, prefix, key, prev, maxListKeys))
}

// serveSorted serves a whole level, entries sorted: at most max entries
// after last. A key listed twice is served twice, which the source's page
// check refuses. A level that goes on carries a sorted cursor.
func serveSorted(entries []listing.Entry, last []byte, max int) (*live.Level, error) {
	if last != nil {
		at, found := slices.BinarySearchFunc(entries, last, func(e listing.Entry, k []byte) int { return bytes.Compare(e.Key, k) })
		if found {
			at++
		}
		entries = entries[at:]
	}

	n := min(len(entries), max)
	lvl := split(entries[:n])
	if n < len(entries) {
		tok, err := levelCursor{sorted: true, last: entries[n-1].Key}.encode()
		if err != nil {
			return nil, err
		}
		lvl.Truncated, lvl.Next = true, tok
	}
	return lvl, nil
}

// firstDescent is the first two neighboring entries whose keys descend,
// or nil. A key listed twice is no descent: it is served twice, which the
// source's page check refuses.
func firstDescent(entries []listing.Entry) [][]byte {
	for i := 1; i < len(entries); i++ {
		if bytes.Compare(entries[i-1].Key, entries[i].Key) > 0 {
			return [][]byte{entries[i-1].Key, entries[i].Key}
		}
	}
	return nil
}

// split is entries, in byte order, as a level: its objects and its
// prefixes.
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

// levelCursor is where a level of listSorted goes on, as a live page
// token's store token carries it.
type levelCursor struct {
	// sorted: the level is served from one answer, sorted.
	sorted bool
	// token is the continuation token a chain in the store's order asks
	// its next answer with: "" for the level's first answer, asked again.
	token string
	// repeat: the answer to token is asked again, a page having served it
	// up to last.
	repeat bool
	// last is the level's last key served so far, nil before any.
	last []byte
}

// The cursor's forms: a sorted level's, a chain's, and a chain's whose
// answer is asked again.
const (
	sortedCursor = "s"
	chainCursor  = "c"
	repeatCursor = "r"
)

// encode is the cursor as a store token: its fields joined by NUL, which
// no key holds.
func (c levelCursor) encode() (string, error) {
	if c.sorted {
		return sortedCursor + "\x00" + string(c.last), nil
	}
	if strings.Contains(c.token, "\x00") {
		return "", fmt.Errorf("%w: a continuation token holding a NUL byte", listing.ErrInvalidPage)
	}
	kind := chainCursor
	if c.repeat {
		kind = repeatCursor
	}
	return strings.Join([]string{kind, c.token, string(c.last)}, "\x00"), nil
}

// decodeLevelCursor reads a store token; "" is the level's start.
func decodeLevelCursor(token string) (levelCursor, error) {
	if token == "" {
		return levelCursor{}, nil
	}

	f := strings.Split(token, "\x00")
	var c levelCursor
	switch {
	case f[0] == sortedCursor && len(f) == 2 && f[1] != "":
		c = levelCursor{sorted: true, last: []byte(f[1])}
	case f[0] == chainCursor && len(f) == 3 && f[1] != "":
		c = levelCursor{token: f[1], last: []byte(f[2])}
	case f[0] == repeatCursor && len(f) == 3 && f[2] != "":
		c = levelCursor{token: f[1], repeat: true, last: []byte(f[2])}
	default:
		return levelCursor{}, fmt.Errorf("%w: not a cursor of a sorted S3 level", listing.ErrInvalidToken)
	}
	if len(c.last) == 0 {
		c.last = nil
	}
	return c, nil
}
