// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"time"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// window is when the rows of some keys were acquired: the listing's
// window, or a refreshed range's. A nil time is not known.
type window struct {
	started, finished *time.Time
}

// older reports whether w dates its rows before o does: it finished
// earlier, or with the same finish it started earlier. An unknown time
// is older than any known one, so that an answer is never dated later
// than a row it holds may be.
func (w window) older(o window) bool {
	if c := compareTime(w.finished, o.finished); c != 0 {
		return c < 0
	}
	return compareTime(w.started, o.started) < 0
}

// compareTime orders times with nil, unknown, first.
func compareTime(a, b *time.Time) int {
	switch {
	case a == nil && b == nil:
		return 0
	case a == nil:
		return -1
	case b == nil:
		return 1
	}
	return a.Compare(*b)
}

// keyRange is the keys from start, included, to end, excluded; a nil end
// is unbounded.
type keyRange struct {
	start, end []byte
}

// exactRange is the range of key alone.
func exactRange(key []byte) keyRange {
	return keyRange{start: key, end: append(bytes.Clone(key), 0)}
}

// prefixRange is the range of the keys that begin with prefix: every key
// for an empty one.
func prefixRange(prefix []byte) keyRange {
	end := bytes.Clone(prefix)
	for len(end) > 0 && end[len(end)-1] == 0xff {
		end = end[:len(end)-1]
	}
	if len(end) == 0 {
		return keyRange{start: prefix}
	}
	end[len(end)-1]++
	return keyRange{start: prefix, end: end}
}

// refreshed is one refreshed range of the manifest and its window.
type refreshed struct {
	keyRange
	window
}

// refreshedOf is the manifest's refreshed ranges, which ParseMetadata
// checked to be in key order and not overlapping.
func refreshedOf(m reader.Metadata) []refreshed {
	out := make([]refreshed, len(m.RefreshedRanges))
	for i, r := range m.RefreshedRanges {
		out[i] = refreshed{keyRange{r.StartKey, r.EndKey}, window{new(r.ListingStartedAt), new(r.ListingFinishedAt)}}
	}
	return out
}

// evidenceOver is the inventory's evidence for an answer about scope, a
// subtree's keys or a key's names (refreshedHolds), drawn from the rows
// of reads. Its window is the oldest among the listing's, when a key of
// reads lies outside every refreshed range, and those of the refreshed
// ranges that reads touch, a range with no rows included; with no
// refreshed range it is the listing's. When the listing proves nothing
// absent but the refreshed ranges hold the question, its Scope is scope
// and Unlocated 0.
func (inv *Inventory) evidenceOver(scope []byte, subtree bool, reads ...keyRange) listing.Evidence {
	e := inv.evidence()
	if len(inv.refreshed) == 0 {
		return e
	}

	var oldest *window
	consider := func(w window) {
		if oldest == nil || w.older(*oldest) {
			oldest = &w
		}
	}
	for _, q := range reads {
		if inv.touchesListing(q, consider) {
			consider(inv.listing)
		}
	}
	if oldest != nil {
		e.Started, e.Finished = clone(oldest.started), clone(oldest.finished)
	}

	if !inv.provable && inv.refreshedHolds(scope, subtree) {
		e.Scope, e.Unlocated = bytes.Clone(scope), new(int64(0))
	}
	return e
}

// proves reports whether the inventory proves absent what it has no row
// for in a question about key: with subtree, the keys that begin with key;
// without, key's names. The listing proves absence in its whole scope, or
// the refreshed ranges hold the question (refreshedHolds).
func (inv *Inventory) proves(key []byte, subtree bool) bool {
	return inv.provable || inv.refreshedHolds(key, subtree)
}

// refreshedHolds reports whether key lies in the inventory's scope and
// the refreshed ranges hold every name on the way to it (ancestors) and,
// with subtree, every key that begins with key, else each of key's names
// ("f" and "f/" for "f"), so that the rows there are those of the complete
// reads the ranges record, whatever the listing missed elsewhere.
func (inv *Inventory) refreshedHolds(key []byte, subtree bool) bool {
	if len(inv.refreshed) == 0 || !inv.inScope(key) {
		return false
	}
	held := inv.ancestorRanges(key)
	if subtree {
		held = append(held, prefixRange(key))
	} else {
		held = append(held, inv.nameRanges(key)...)
	}
	for _, q := range held {
		if inv.touchesListing(q, func(window) {}) {
			return false
		}
	}
	return true
}

// ancestorRanges are the ranges of the names on the way to a local key
// (ancestors), whose rows say whether anything at or under it can be
// absent.
func (inv *Inventory) ancestorRanges(key []byte) []keyRange {
	var out []keyRange
	for _, a := range inv.ancestors(key) {
		out = append(out, exactRange(a))
	}
	return out
}

// touchesListing hands consider the window of every refreshed range that
// overlaps q, and reports whether a key of q lies outside all of them,
// where the rows are the listing's.
func (inv *Inventory) touchesListing(q keyRange, consider func(window)) bool {
	gap := false
	cur := q.start
	for _, r := range inv.refreshed {
		if q.end != nil && bytes.Compare(r.start, q.end) >= 0 {
			break
		}
		if bytes.Compare(r.end, cur) <= 0 {
			continue
		}
		if bytes.Compare(r.start, cur) > 0 {
			gap = true
		}
		consider(r.window)
		cur = r.end
	}
	return gap || q.end == nil || bytes.Compare(cur, q.end) < 0
}
