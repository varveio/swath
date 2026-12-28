// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"sort"
	"time"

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

// evidenceOver is the inventory's evidence for an answer about keys that
// begin with scope, drawn from the rows of reads. Its window is the oldest
// among the listing's, when a key of reads lies outside every refreshed
// range, and those of the refreshed ranges that reads touch, a range with
// no rows included; with no refreshed range it is the listing's. When the
// listing proves nothing absent but the refreshed ranges hold every key
// that begins with scope (refreshedHolds), its Scope is scope and
// Unlocated 0: Scope is a prefix, so an answer about a key's names alone
// (a Lookup) narrows it only when the refresh read the whole prefix. The
// places a partial range records are located, and leave Unlocated as it
// is; a range whose places were too many to record makes it nil where
// reads touch the range, and is never narrowed to. While such a range
// lies anywhere in the scope, an answer keeps the scope only with
// Unlocated nil, and is narrowed to scope where it would otherwise
// prove absence there.
func (inv *Inventory) evidenceOver(scope []byte, reads ...keyRange) listing.Evidence {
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
			consider(window{inv.base.Started, inv.base.Finished})
		}
	}
	if oldest != nil {
		e.Started, e.Finished = clone(oldest.started), clone(oldest.finished)
	}

	if _, t := inv.gapsIn(reads); t.any() {
		e.Unlocated = nil
		return e
	}
	_, t := inv.gapsIn([]keyRange{prefixRange(scope)})
	truncated := t.any()
	switch {
	case !truncated && inv.inScope(scope) && (inv.truncated || !inv.provable) && (inv.provable || inv.refreshedHolds(scope, true)):
		e.Scope, e.Unlocated = bytes.Clone(scope), new(int64(0))
	case inv.truncated:
		// Places counted alone lie somewhere in the listing's scope: no
		// count holds for it.
		e.Unlocated = nil
	}
	return e
}

// proves reports whether the inventory proves absent what it has no row
// for in a question about key: with subtree, the keys that begin with key;
// without, key's names. No place a refreshed range's read could not read
// leaves out a key of the question (gapsIn), and the listing proves
// absence in its whole scope, or the refreshed ranges hold the question
// (refreshedHolds).
func (inv *Inventory) proves(key []byte, subtree bool) bool {
	if located, t := inv.gapsIn(inv.question(key, subtree)); len(located) > 0 || t.any() {
		return false
	}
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
	if inv.rows.hierarchical() {
		for i, c := range key {
			if c == '/' && i > 0 && !inv.inRefreshed(key[:i]) {
				return false
			}
		}
	}

	held := []keyRange{prefixRange(key)}
	if !subtree {
		held = inv.nameRanges(key)
	}
	for _, q := range held {
		if inv.touchesListing(q, func(window) {}) {
			return false
		}
	}
	return true
}

// inRefreshed reports whether key lies in a refreshed range, and so does
// the range of key alone: no key sorts between key and key+"\x00". It
// searches the ranges, which are in key order and do not overlap, and
// copies nothing, so that checking every name on the way to a deep key
// costs no more than the key's own length.
func (inv *Inventory) inRefreshed(key []byte) bool {
	i := sort.Search(len(inv.refreshed), func(i int) bool { return bytes.Compare(inv.refreshed[i].EndKey, key) > 0 })
	return i < len(inv.refreshed) && bytes.Compare(inv.refreshed[i].StartKey, key) <= 0
}

// touchesListing hands consider the window of every refreshed range that
// overlaps q, and reports whether a key of q lies outside all of them,
// where the rows are the listing's.
// outsideRefreshed are the parts of q that no refreshed range holds, in
// key order.
func (inv *Inventory) outsideRefreshed(q keyRange) []keyRange {
	var out []keyRange
	cur := q.start
	first := sort.Search(len(inv.refreshed), func(i int) bool {
		return bytes.Compare(inv.refreshed[i].EndKey, q.start) > 0
	})
	for i := first; i < len(inv.refreshed); i++ {
		r := &inv.refreshed[i]
		if q.end != nil && bytes.Compare(r.StartKey, q.end) >= 0 {
			break
		}
		if bytes.Compare(r.StartKey, cur) > 0 {
			out = append(out, keyRange{start: cur, end: r.StartKey})
		}
		if bytes.Compare(r.EndKey, cur) > 0 {
			cur = r.EndKey
		}
	}
	if q.end == nil || bytes.Compare(cur, q.end) < 0 {
		out = append(out, keyRange{start: cur, end: q.end})
	}
	return out
}

func (inv *Inventory) touchesListing(q keyRange, consider func(window)) bool {
	gap := false
	cur := q.start
	first := sort.Search(len(inv.refreshed), func(i int) bool {
		return bytes.Compare(inv.refreshed[i].EndKey, q.start) > 0
	})
	for i := first; i < len(inv.refreshed); i++ {
		r := &inv.refreshed[i]
		if q.end != nil && bytes.Compare(r.StartKey, q.end) >= 0 {
			break
		}
		if bytes.Compare(r.StartKey, cur) > 0 {
			gap = true
		}
		consider(window{&r.ListingStartedAt, &r.ListingFinishedAt})
		cur = r.EndKey
	}
	return gap || q.end == nil || bytes.Compare(cur, q.end) < 0
}
