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
