// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/varveio/swath/internal/counters"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
)

// Backblaze B2's ListObjectVersions departs from S3's in two ways
// (measured 2026-11-27; providers/s3.md#s3-compatible-stores):
//
//   - a page lists all its delete markers, then all its versions, each
//     run in key order and newest first, where S3 sends one sequence;
//   - on a continuation (version-id-marker), the first entry of the
//     marker's key is marked IsLatest.
//
// The page cuts are right (NextKeyMarker is the last entry in S3's order),
// so each page is repaired alone. B2 orders a key's entries by
// LastModified (a multipart upload's is its start, and B2 lists and
// serves by it), at millisecond resolution, so a stable sort by key, then
// LastModified newest first, restores the order. A delete marker and a
// version of one key in the same millisecond cannot be placed: the page
// is invalid. Entries of the marker's key on a version-id-marker
// continuation are older than an entry already listed, so none is the
// latest.

// b2MaxBound is the longest start-after or key-marker B2 accepts: 1,023
// bytes, though its keys reach 1,024 (a stored key of 1,024 bytes is
// refused as a bound: 400 InvalidRequest, "File name in UTF8 must be no
// more than 1024 bytes"). Prefixes of 1,024 bytes are accepted.
const b2MaxBound = 1023

// Compat is which S3-compatible store a bucket is on, and so which of its
// differences from S3 a listing allows for (Options.Compat, --s3-compat).
// It is the one statement of the store's kind: the listing (Options.Listing)
// and the B2 repairs both follow it.
type Compat string

// The stores.
const (
	// CompatAuto decides by the endpoint's host (Options.endpoint):
	// *.r2.cloudflarestorage.com is CompatR2, *.backblazeb2.com is
	// CompatB2, and any other is CompatS3.
	CompatAuto Compat = "auto"
	// CompatS3 allows for none: the store must answer as S3 does.
	CompatS3 Compat = "s3"
	// CompatR2 is Cloudflare R2, which does not list keys in byte order:
	// ListingAuto walks folders there (listing.go). For R2 behind another
	// host name.
	CompatR2 Compat = "r2"
	// CompatB2 allows for Backblaze B2's (this file), for B2 behind
	// another host name.
	CompatB2 Compat = "b2"
)

// ParseCompat is the store s names: auto, s3, r2 or b2.
func ParseCompat(s string) (Compat, error) {
	switch c := Compat(s); c {
	case CompatAuto, CompatS3, CompatR2, CompatB2:
		return c, nil
	}
	return "", errors.New("want auto, s3, r2 or b2")
}

// store is the store the bucket is on: Options.Compat, or with CompatAuto
// what the endpoint's host says (CompatS3, CompatR2 or CompatB2, never
// CompatAuto). No request is made.
func (o *Options) store() (Compat, error) {
	switch o.Compat {
	case CompatAuto, "":
		switch e := o.endpoint(); {
		case source.CloudflareR2(e):
			return CompatR2, nil
		case source.Backblaze(e):
			return CompatB2, nil
		}
		return CompatS3, nil
	case CompatS3, CompatR2, CompatB2:
		return o.Compat, nil
	}
	return "", fmt.Errorf("s3: unknown store %q (auto, s3, r2 or b2)", o.Compat)
}

// b2 reports whether the listing allows for B2's differences.
func (o *Options) b2() (bool, error) {
	s, err := o.store()
	return s == CompatB2, err
}

// acceptBound is the start bounds the store takes (Description.AcceptBound):
// on B2 none over b2MaxBound, so the engine sends the longest prefix of a
// key that fits (keyrange's safeStart) and drops the keys at or below the
// key itself, and never splits at such a key.
func acceptBound(b2 bool) func(string) bool {
	if !b2 {
		return AcceptBound
	}
	return func(s string) bool { return len(s) <= b2MaxBound && AcceptBound(s) }
}

// The B2 repairs' counters in the versions listing's table
// (versionsCounters), after the range listing's.
const (
	cB2Reordered = cRawPrefix + 1 + iota
	cB2LatestCleared
)

var b2VersionsCounters = []counters.Def{
	{Key: "b2.versions_reordered", Kind: counters.Count, Unit: "pages", Help: "Backblaze B2 ListObjectVersions pages whose delete markers came before their versions, put in S3's order (key, then newest first)"},
	{Key: "b2.latest_cleared", Kind: counters.Count, Unit: "entries", Help: "Backblaze B2 entries marked IsLatest on a version-id-marker continuation, of the marker's key, where none can be the latest; cleared"},
}

// b2Versions repairs one B2 page in place: it returns whether the entries
// were reordered and how many IsLatest flags were cleared.
func b2Versions(in *client.VersionsInput, out *client.VersionPage) (reordered bool, cleared int, err error) {
	v := out.Versions
	byKeyNewest := func(a, b client.Version) int {
		return cmp.Or(strings.Compare(a.Key, b.Key), cmp.Compare(b.Mtime, a.Mtime))
	}
	if !slices.IsSortedFunc(v, byKeyNewest) {
		slices.SortStableFunc(v, byKeyNewest)
		reordered = true
	}
	for i := 1; i < len(v); i++ {
		if byKeyNewest(v[i-1], v[i]) == 0 && v[i-1].DeleteMarker != v[i].DeleteMarker {
			return false, 0, fmt.Errorf("%w: a delete marker and a version of %q share a LastModified, so Backblaze B2's order cannot be restored",
				objhttp.ErrInvalidPage, v[i].Key)
		}
	}
	if in.VersionIDMarker != "" {
		for i := range v {
			if v[i].Key == in.KeyMarker && v[i].IsLatest {
				v[i].IsLatest = false
				cleared++
			}
		}
	}
	return reordered, cleared, nil
}

// B2 refuses its own continuation token after a page whose last entry is a
// key over b2MaxBound bytes (the token is that key, and B2 applies the
// bound's limit to it), so every token-following client stops there (the
// AWS CLI, rclone's S3 and B2 backends, 2026-11-27). b2Restart is the
// token swath gives such a page instead: the last entry behind a NUL, which
// no B2 token (base64) starts with. Its next request is start-after the
// longest prefix of the entry B2 takes, the entries at or below the entry
// itself dropped: listed by this chain already.
const b2Restart = "\x00"

// b2Past marks a token of B2's own that swath hands on with where it stands,
// because the page it came with, a restart's, ends below what the chain has
// listed.
const b2Past = "\x01"

// b2Point is where a chain of restarts stands: at, the key of the last one,
// and point, the key up to which the chain has listed everything (at, or a
// greater one an earlier restart was for). A page drops the entries at or
// below point. Each restart must have a greater point than the one before, or
// the same and a greater start (b2Start), or it would list the same pages
// again: so the chain ends.
type b2Point struct{ at, point string }

// b2Parse is token's position and the token to send: "" for a restart, B2's
// own otherwise. No name in B2 holds the NUL that separates the parts.
func b2Parse(token string) (native string, p b2Point) {
	if s, ok := strings.CutPrefix(token, b2Restart); ok {
		p.at, p.point, _ = strings.Cut(s, "\x00")
	} else if s, ok := strings.CutPrefix(token, b2Past); ok {
		native, s, _ = strings.Cut(s, "\x00")
		p.at, p.point, _ = strings.Cut(s, "\x00")
	} else {
		return token, p
	}
	p.point = max(p.at, p.point)
	return native, p
}

// b2Continue rewrites a B2 page's continuation: the position of the request
// it answered and the page as B2 sent it. It drops what a restart listed
// again and returns the token to hand on.
func b2Continue(p b2Point, out *client.Page) (token string, restarted bool, err error) {
	raw := lastEntry(out)
	if p.point != "" {
		out.Contents = slices.DeleteFunc(out.Contents, func(o client.Object) bool { return o.Key <= p.point })
		out.CommonPrefixes = slices.DeleteFunc(out.CommonPrefixes, func(cp string) bool { return cp <= p.point })
	}
	switch {
	case !out.IsTruncated || out.NextContinuationToken == "": // truncated without a token: the caller's to refuse
		return out.NextContinuationToken, false, nil
	case len(raw) <= b2MaxBound && raw < p.point:
		return b2Past + out.NextContinuationToken + "\x00" + p.at + "\x00" + p.point, false, nil
	case len(raw) <= b2MaxBound:
		return out.NextContinuationToken, false, nil
	case p.at != "" && raw <= p.point && b2Start(raw) <= b2Start(p.at):
		return "", false, fmt.Errorf("%w: Backblaze B2 cannot continue past %q: more than a page of keys share its longest prefix that B2 takes as a start-after",
			objhttp.ErrInvalidPage, raw)
	case raw < p.point:
		return b2Restart + raw + "\x00" + p.point, true, nil
	}
	return b2Restart + raw, true, nil
}

// lastEntry is the greatest key or common prefix of a page ("" for none).
// Keys come in byte order; B2's common prefixes need not (it sorts them by
// their URL-encoded text), so all of them are compared.
func lastEntry(out *client.Page) string {
	var last string
	if n := len(out.Contents); n > 0 {
		last = out.Contents[n-1].Key
	}
	if len(out.CommonPrefixes) > 0 {
		last = max(last, slices.Max(out.CommonPrefixes))
	}
	return last
}

// b2Start is the longest prefix of key, on a scalar boundary, that B2
// takes as a start-after.
func b2Start(key string) string {
	s := key
	for len(s) > b2MaxBound {
		_, n := utf8.DecodeLastRuneInString(s)
		s = s[:len(s)-n]
	}
	return s
}

// b2FolderStart is where a listing of prefix restarts after key: b2Start,
// unless that is the prefix itself. From a start-after at the
// prefix B2 answers a delimited listing with an empty page marked final,
// though keys follow (measured 2026-12-23; without the delimiter it lists
// them), so the listing starts below the prefix, at the folder's first key.
func b2FolderStart(prefix, key string) string {
	s := b2Start(key)
	if len(s) > len(prefix) || prefix == "" {
		return s
	}
	_, n := utf8.DecodeLastRuneInString(prefix)
	return prefix[:len(prefix)-n]
}

// b2Restarts reports whether a delimited listing goes on as B2 needs
// (b2List): b2, but not on a Cloudflare R2 endpoint, whatever Compat
// says. R2 does not list in byte order, so a restart at a key loses others.
func b2Restarts(b2 bool, endpoint string) bool { return b2 && !source.CloudflareR2(endpoint) }

// b2List is one page of a listing (in: its prefix, with or without the
// delimiter "/", and a start, a token of B2's or a restart), its
// continuation one B2 takes. A restart lists again the entries that share
// its start, so it asks for a whole page however few in.MaxKeys names. With
// cut the page is cut to that many, and the next restarts after the last one
// kept; without, the caller takes the whole page, and goes on by B2's own
// token where the page does not end on a long key again.
func b2List(ctx context.Context, c interface {
	ListObjectsV2(context.Context, *client.ListInput) (*client.Page, error)
}, in client.ListInput, cut bool) (out *client.Page, restarted bool, err error) {
	asked := in.MaxKeys
	native, p := b2Parse(in.ContinuationToken)
	if in.ContinuationToken = native; p.at != "" {
		in.MaxKeys = maxListKeys
		if native == "" {
			in.StartAfter = b2FolderStart(in.Prefix, p.at)
		}
	}
	if out, err = c.ListObjectsV2(ctx, &in); err != nil {
		return nil, false, err
	}
	if p.at != "" { // before entries below the restart are dropped unseen
		if err := inPrefix(in.Prefix, out.Contents, func(o *client.Object) string { return o.Key }, out.CommonPrefixes); err != nil {
			return nil, false, err
		}
	}
	if out.NextContinuationToken, restarted, err = b2Continue(p, out); err != nil {
		return nil, false, err
	}
	if n := len(out.Contents) + len(out.CommonPrefixes); cut && p.at != "" && asked > 0 && n > asked && (!out.IsTruncated || out.NextContinuationToken != "") {
		names := slices.Clone(out.CommonPrefixes)
		for i := range out.Contents {
			names = append(names, out.Contents[i].Key)
		}
		slices.Sort(names)
		last := names[asked-1]
		out.Contents = slices.DeleteFunc(out.Contents, func(o client.Object) bool { return o.Key > last })
		out.CommonPrefixes = slices.DeleteFunc(out.CommonPrefixes, func(cp string) bool { return cp > last })
		out.IsTruncated, out.NextContinuationToken, restarted = true, b2Restart+last, true
	}
	return out, restarted, nil
}
