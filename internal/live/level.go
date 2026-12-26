// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package live

import (
	"bytes"
	"slices"

	"github.com/varveio/swath/reader/listing"
)

// After is what one answer serves of a level's entries, sorted by key: at
// most max of those after the key last (nil for the level's start), and
// whether more follow them.
func After(sorted []listing.Entry, last []byte, max int) (entries []listing.Entry, more bool) {
	if last != nil {
		at, found := slices.BinarySearchFunc(sorted, last, func(e listing.Entry, k []byte) int { return bytes.Compare(e.Key, k) })
		if found {
			at++
		}
		sorted = sorted[at:]
	}
	n := min(len(sorted), max)
	return sorted[:n], n < len(sorted)
}

// Split is entries, in byte order, as a level: its objects and its common
// prefixes.
func Split(entries []listing.Entry) *Level {
	lvl := &Level{}
	for _, e := range entries {
		if e.Kind == listing.KindPrefix {
			lvl.Prefixes = append(lvl.Prefixes, e.Key)
			continue
		}
		lvl.Objects = append(lvl.Objects, e)
	}
	return lvl
}

// FirstDescent is the keys of the first two neighboring entries that
// descend, or nil. A key listed twice is no descent: it is refused later.
func FirstDescent(entries []listing.Entry) [][]byte {
	for i := 1; i < len(entries); i++ {
		if bytes.Compare(entries[i-1].Key, entries[i].Key) > 0 {
			return [][]byte{entries[i-1].Key, entries[i].Key}
		}
	}
	return nil
}
