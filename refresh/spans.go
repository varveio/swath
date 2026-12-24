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
	// entryKeys: a local tree's keys, in which a directory has a row of
	// its own, keyed with a trailing "/", and a file's key ends without
	// one. A prefix is a directory's key.
	entryKeys
)

// ruleOf is the key rule of the listings of schema id. A schema this
// build does not know is ErrIncompatibleDataset.
func ruleOf(id reader.SchemaID) (keyRule, error) {
	if id == reader.LocalV1 {
		return entryKeys, nil
	}
	if id == reader.ExternalV1 {
		return 0, fmt.Errorf("%w: another tool made the listing, of a source swath does not read", ErrIncompatibleDataset)
	}
	if _, ok := reader.Schema(id); !ok {
		return 0, fmt.Errorf("%w: the listing's schema is %s, which this build does not know", ErrIncompatibleDataset, id)
	}
	return objectKeys, nil
}

// filters are the filters a listing of a source of the rule applies of
// itself, among which a saved listing's must be for a read to replace its
// rows (admitCoverage): a local tree's keeps to its root's filesystem, an
// object store's applies none. A read where the source is takes them from
// its listing; a patch carried from it (ApplyPatch) from its rule.
func (r keyRule) filters() []reader.Filter {
	if r == entryKeys {
		return []reader.Filter{{Filter: "one_file_system"}}
	}
	return nil
}

// checkPrefix refuses, with listing.ErrInvalidRequest, a prefix of the
// wrong form for the rule: an object store's must be UTF-8, as every
// object key is; a local one a directory's key below the root ("a/b/"),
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
		return fmt.Errorf("%w: a local prefix is a directory's key, ending in /", listing.ErrInvalidRequest)
	}
	for name := range strings.SplitSeq(dir, "/") {
		if name == "" || name == "." || name == ".." {
			return fmt.Errorf("%w: a local prefix has a name that is empty, . or ..", listing.ErrInvalidRequest)
		}
	}
	return nil
}

// admitScope refuses, with ErrIncompatibleDataset, a listing whose scope
// s a listing of prefix does not restate rows of. An object listing's
// scope must hold every key that begins with prefix: the whole bucket
// does, and a listing of the prefix "p" holds a prefix that begins with
// "p". A local listing must be of its whole root: one of part of a root
// keys its rows by more than the path below the source.
func (r keyRule) admitScope(s *reader.Scope, prefix string) error {
	switch {
	case s == nil || s.Kind == nil:
		return fmt.Errorf("%w: the manifest records no scope", ErrIncompatibleDataset)
	case *s.Kind == "whole":
		return nil
	case r == objectKeys && *s.Kind == "prefix" && (s.Prefix == nil || strings.HasPrefix(prefix, *s.Prefix)):
		return nil
	case r == entryKeys:
		return fmt.Errorf("%w: the listing's scope is not the whole root", ErrIncompatibleDataset)
	}
	return fmt.Errorf("%w: the listing's scope does not hold the prefix", ErrIncompatibleDataset)
}

// replaced are the key ranges a listing of prefix restates, in key order.
//
// Object keys: every key that begins with the prefix, one range.
//
// Entry keys, prefix "a/b/": for each directory above it (above), the key
// of a file of its name and its own ("a", "a/"); then the key of a file
// of the directory's name ("a/b") and every key that begins with the
// prefix, the directory's own among them.
func (r keyRule) replaced(prefix string) []keyRange {
	if r == objectKeys {
		return []keyRange{prefixRange(prefix)}
	}
	var out []keyRange
	for _, a := range above(prefix) {
		out = append(out, exactRange(a[:len(a)-1]), exactRange(a))
	}
	return append(out, exactRange(prefix[:len(prefix)-1]), prefixRange(prefix))
}

// above are the keys of the directories strictly above the directory
// prefix and below the root, in key order: "a/" and "a/b/" for "a/b/c/".
func above(prefix string) []string {
	var out []string
	for i := range len(prefix) - 1 {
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

// within is w moved within b: each of its times no earlier than b's start
// and no later than its end.
func (w window) within(b window) window {
	clamp := func(t time.Time) time.Time {
		switch {
		case t.Before(b.Started):
			return b.Started
		case t.After(b.Finished):
			return b.Finished
		}
		return t
	}
	return window{Started: clamp(w.Started), Finished: clamp(w.Finished)}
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
