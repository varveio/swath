// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"bytes"
	"fmt"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// keyRule is how the keys of a kind of listing name what a prefix holds.
type keyRule int

const (
	// objectKeys: an object store's keys, flat. A prefix names every key
	// that begins with it.
	objectKeys keyRule = iota
	// entryKeys: a tree's keys (reader.SchemaSpec.Tree), in which a
	// directory has a row of its own, keyed with a trailing "/", and a
	// file's key ends without one. A prefix is a directory's key.
	entryKeys
)

// ruleOf is the key rule of the listings of schema id. A schema this
// build does not know is ErrIncompatibleDataset.
func ruleOf(id reader.SchemaID) (keyRule, error) {
	spec, ok := reader.Schema(id)
	switch {
	case !ok:
		return 0, fmt.Errorf("%w: the listing's schema is %s, which this build does not know", ErrIncompatibleDataset, id)
	case spec.Tree:
		return entryKeys, nil
	}
	return objectKeys, nil
}

// checkPrefix refuses, with listing.ErrInvalidRequest, a prefix of the
// wrong form for the rule: an object store's must be UTF-8, as every
// object key is; a tree's a directory's key below the root ("a/b/"),
// whose names are not empty, "." or "..".
func (r keyRule) checkPrefix(prefix string) error {
	if r == objectKeys {
		if !utf8.ValidString(prefix) {
			return fmt.Errorf("%w: an object store's prefix is UTF-8", listing.ErrInvalidRequest)
		}
		return nil
	}
	dir, ok := strings.CutSuffix(prefix, "/")
	if !ok {
		return fmt.Errorf("%w: a tree's prefix is a directory's key, ending in /", listing.ErrInvalidRequest)
	}
	for name := range strings.SplitSeq(dir, "/") {
		if name == "" || name == "." || name == ".." {
			return fmt.Errorf("%w: a tree's prefix has a name that is empty, . or ..", listing.ErrInvalidRequest)
		}
	}
	return nil
}

// admitScope refuses, with ErrIncompatibleDataset, a listing of schema id
// whose scope s a listing of prefix does not restate rows of, and returns
// the key of the directory a tree's listing is of ("" for the root),
// below which a listing of prefix restates directories (replaced).
//
// An object listing's scope must hold every key that begins with prefix:
// the whole bucket does, and a listing of the prefix "p" holds a prefix
// that begins with "p". A tree's listing must be of its whole root or of
// a directory above prefix: it holds the directory's subtree, keyed from
// the root, without the directory's own row. A local listing must be of
// its whole root: one of a held directory keys its rows by a base the
// manifest does not tell from the directory's key (localfs.OpenHeld).
func (r keyRule) admitScope(id reader.SchemaID, s *reader.Scope, prefix string) (string, error) {
	switch {
	case s == nil || s.Kind == nil:
		return "", fmt.Errorf("%w: the manifest records no scope", ErrIncompatibleDataset)
	case *s.Kind == "whole":
		return "", nil
	case id == reader.LocalV1:
		return "", fmt.Errorf("%w: the listing's scope is not the whole root", ErrIncompatibleDataset)
	case *s.Kind != "prefix":
		return "", fmt.Errorf("%w: the manifest records a scope of kind %q", ErrIncompatibleDataset, *s.Kind)
	case r == objectKeys && (s.Prefix == nil || strings.HasPrefix(prefix, *s.Prefix)):
		return "", nil
	case r == entryKeys && s.Prefix != nil && prefix == *s.Prefix:
		return "", fmt.Errorf("%w: a listing of a directory takes a refresh below the directory, not of it", ErrIncompatibleDataset)
	case r == entryKeys && s.Prefix != nil && r.checkPrefix(*s.Prefix) == nil && strings.HasPrefix(prefix, *s.Prefix):
		return *s.Prefix, nil
	}
	return "", fmt.Errorf("%w: the listing's scope does not hold the prefix", ErrIncompatibleDataset)
}

// replaced are the key ranges a listing of prefix restates, in key order,
// in a listing of the tree's directory scope ("" for the root;
// admitScope).
//
// Object keys: every key that begins with the prefix, one range.
//
// Entry keys, prefix "a/b/": for each directory above it and below the
// scope (above), the key of a file of its name and its own ("a", "a/");
// then the key of a file of the directory's name ("a/b") and every key
// that begins with the prefix, the directory's own among them.
func (r keyRule) replaced(scope, prefix string) []keyRange {
	if r == objectKeys {
		return []keyRange{prefixRange(prefix)}
	}
	var out []keyRange
	for _, a := range above(scope, prefix) {
		out = append(out, exactRange(a[:len(a)-1]), exactRange(a))
	}
	return append(out, exactRange(prefix[:len(prefix)-1]), prefixRange(prefix))
}

// above are the keys of the directories strictly above the directory
// prefix and strictly below the directory scope ("" for the root), in key
// order: "a/" and "a/b/" for "a/b/c/" below the root, "a/b/" below "a/".
func above(scope, prefix string) []string {
	var out []string
	for i := len(scope); i < len(prefix)-1; i++ {
		if prefix[i] == '/' {
			out = append(out, prefix[:i+1])
		}
	}
	return out
}

// keyRange is the keys from Start, included, to End, excluded; a nil End
// is past every key.
type keyRange struct {
	Start, End []byte
}

// exactRange is the range of key alone.
func exactRange(key string) keyRange {
	return keyRange{Start: []byte(key), End: append([]byte(key), 0)}
}

// prefixRange is the range of every key that begins with p: to the end of
// the keys when no key above p's lacks it (p empty or all 0xff).
func prefixRange(p string) keyRange {
	end := []byte(p)
	for len(end) > 0 && end[len(end)-1] == 0xff {
		end = end[:len(end)-1]
	}
	if len(end) == 0 {
		return keyRange{Start: []byte(p)}
	}
	end[len(end)-1]++
	return keyRange{Start: []byte(p), End: end}
}

// overlaps reports whether r and o share a key.
func (r keyRange) overlaps(o keyRange) bool {
	return (o.End == nil || bytes.Compare(r.Start, o.End) < 0) && (r.End == nil || bytes.Compare(o.Start, r.End) < 0)
}

// window is when a read ran.
type window struct {
	Started, Finished time.Time
}

// datedRange is a replaced key range and the window of the read that
// restated it, and the places that read could not read: the walked
// range's, none for a directory above it read by its lookup.
type datedRange struct {
	keyRange
	window
	gaps gaps
}

// dateRanges is ranges, each with windows[i], the window of the read
// that restated it. A window whose end precedes its start on the wall
// clock, which a clock stepped back during the read gives (the monotonic
// clock hides it from time.Time's comparisons, and a manifest keeps wall
// times only), dates nothing: it is ErrIncompleteWalk.
func dateRanges(ranges []keyRange, windows []window) ([]datedRange, error) {
	if len(windows) != len(ranges) {
		return nil, fmt.Errorf("refresh: %d windows for %d ranges", len(windows), len(ranges))
	}
	out := make([]datedRange, len(ranges))
	for i, kr := range ranges {
		w := windows[i]
		if w.Finished.Round(0).Before(w.Started.Round(0)) {
			return nil, fmt.Errorf("%w: the wall clock went back during the read (%v to %v)", ErrIncompleteWalk, w.Started.Round(0), w.Finished.Round(0))
		}
		out[i] = datedRange{keyRange: kr, window: w}
	}
	return out, nil
}
