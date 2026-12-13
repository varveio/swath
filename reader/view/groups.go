// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"cmp"
	"math"
	"slices"
	"strings"
	"time"

	"github.com/varveio/swath/reader/listing"
)

// optional is an int64 a row may lack.
type optional struct {
	v  int64
	ok bool
}

// item is one counted entry as a summary groups it: its storage class
// when the split asks for one, its size, space on disk and last change in
// microseconds, and whether it is a folder marker when the summary counts
// them.
type item struct {
	class     []byte
	classed   bool
	size      optional
	allocated optional
	modified  optional
	marker    bool
}

// itemOf is the item of an entry, its class taken only when the split
// asks for it.
func itemOf(e *listing.Entry, split listing.Split) item {
	it := item{size: optionalOf(e.Size), allocated: optionalOf(e.AllocatedBytes)}
	if e.LastModified != nil {
		it.modified = optional{v: e.LastModified.UnixMicro(), ok: true}
	}
	if split.StorageClass && e.StorageClass != nil {
		it.class, it.classed = []byte(*e.StorageClass), true
	}
	return it
}

func optionalOf(p *int64) optional {
	if p == nil {
		return optional{}
	}
	return optional{v: *p, ok: true}
}

// band is the size band of a size among bounds: the number of bounds not
// above it; -1 for no size when there are bounds, and 0 when there are
// none.
func band(size optional, bounds []int64) int {
	switch {
	case len(bounds) == 0:
		return 0
	case !size.ok:
		return -1
	case len(bounds) > 8:
		n, found := slices.BinarySearch(bounds, size.v)
		if found {
			n++
		}
		return n
	}
	n := 0 // a few bounds, ascending: counted faster than searched
	for n < len(bounds) && bounds[n] <= size.v {
		n++
	}
	return n
}

// sum is a sum of byte counts, none negative: v adds the values the
// counted entries have, missing counts those without one, and overflow
// says v passed an int64, after which it adds nothing.
type sum struct {
	v        int64
	missing  int64
	overflow bool
}

// sumOf is the sum a Totals' known sum, missing count and overflow give.
func sumOf(known *int64, missing int64, overflow bool) sum {
	s := sum{missing: missing, overflow: overflow}
	if known != nil {
		s.v = *known
	}
	return s
}

func (s *sum) add(x optional) {
	switch {
	case !x.ok:
		s.missing++
	case s.overflow:
	case s.v > math.MaxInt64-x.v:
		s.overflow = true
	default:
		s.v += x.v
	}
}

func (s *sum) merge(from sum) {
	s.missing += from.missing
	s.overflow = s.overflow || from.overflow
	s.add(optional{v: from.v, ok: true})
}

// totals are a sum's figures in the Totals of entries: the whole, nil
// once a value is missing or it overflows; the known part, nil when it
// overflows or there are entries and none has a value; the missing count
// and the overflow.
func (s sum) totals(entries int64) (whole, known *int64, missing int64, overflow bool) {
	if !s.overflow && (s.missing < entries || entries == 0) {
		known = new(s.v)
	}
	if s.missing == 0 && !s.overflow {
		whole = known
	}
	return whole, known, s.missing, s.overflow
}

// groupKey names a group: its storage class, if any, and size band.
type groupKey struct {
	class   string
	classed bool
	band    int
}

// tally is the totals of one group, which holds at least one entry.
type tally struct {
	key groupKey

	entries   int64
	bytes     sum
	allocated sum
	markers   int64
	// newest is the latest change in microseconds; undated says a counted
	// entry has none, which leaves the group's Newest nil.
	newest  int64
	undated bool
}

// is reports whether it, in band, falls in the group.
func (t *tally) is(it item, band int) bool {
	return t.key.band == band && t.key.classed == it.classed && t.key.class == string(it.class)
}

func (t *tally) add(it *item) {
	t.entries++
	t.bytes.add(it.size)
	t.allocated.add(it.allocated)
	if it.marker {
		t.markers++
	}
	switch {
	case !it.modified.ok:
		t.undated = true
	case it.modified.v > t.newest:
		t.newest = it.modified.v
	}
}

func (t *tally) merge(from *tally) {
	t.entries += from.entries
	t.bytes.merge(from.bytes)
	t.allocated.merge(from.allocated)
	t.markers += from.markers
	t.undated = t.undated || from.undated
	t.newest = max(t.newest, from.newest)
}

// tallies are the groups of a set's counted entries, in no order. A split
// names few groups, so they are a short list, and last is the index of
// the group the previous entry fell in, which the next one most often
// shares.
type tallies struct {
	list []tally
	last int
}

// add counts it in its group, which it starts if none has it.
func (ts *tallies) add(it item, bounds []int64) {
	ts.group(it, band(it.size, bounds)).add(&it)
}

// group returns the group of it, in band, which it starts if none has
// it. The pointer is valid until the next call.
func (ts *tallies) group(it item, band int) *tally {
	if ts.last < len(ts.list) && ts.list[ts.last].is(it, band) {
		return &ts.list[ts.last]
	}
	for i := range ts.list {
		if ts.list[i].is(it, band) {
			ts.last = i
			return &ts.list[i]
		}
	}
	ts.list = append(ts.list, tally{key: groupKey{class: string(it.class), classed: it.classed, band: band}, newest: math.MinInt64})
	ts.last = len(ts.list) - 1
	return &ts.list[ts.last]
}

// cursor counts the items of one batch: it keeps the group the previous
// item fell in, and that item's class bytes, borrowed from the batch. The
// next item of the same band whose class bytes are the same, or equal,
// most often the next row's, falls in that group too, found without
// comparing it with the groups' names.
type cursor struct {
	t       *tally
	band    int
	class   []byte
	classed bool
}

// add counts it in ts, in its group.
func (c *cursor) add(ts *tallies, it *item, bounds []int64) {
	b := band(it.size, bounds)
	if c.t == nil || b != c.band || it.classed != c.classed || !sameBytes(it.class, c.class) {
		c.t = ts.group(*it, b)
		c.band, c.class, c.classed = b, it.class, it.classed
	}
	c.t.add(it)
}

// sameBytes reports whether a and b hold equal bytes, without comparing
// them when they are the same bytes: a dictionary-encoded column's values
// are.
func sameBytes(a, b []byte) bool {
	return len(a) == len(b) && (len(a) == 0 || &a[0] == &b[0] || string(a) == string(b))
}

// merge adds from's groups to into's. It copies them, and leaves from
// unchanged: from may be merged into several results.
func merge(into, from *tallies) {
	for k := range from.list {
		f := &from.list[k]
		i := slices.IndexFunc(into.list, func(t tally) bool { return t.key == f.key })
		if i < 0 {
			into.list = append(into.list, *f)
			continue
		}
		into.list[i].merge(f)
	}
}

// divides reports whether a split asks for groups.
func divides(s listing.Split) bool {
	return s.StorageClass || len(s.SizeBounds) > 0
}

// summarized returns a set's totals, the recombination of its groups,
// and the groups when the split asks for them and there are any, in the
// contract's order.
func summarized(ts tallies, s listing.Split) (listing.Totals, []listing.Group) {
	groups := make([]listing.Group, len(ts.list))
	for i := range ts.list {
		groups[i] = group(&ts.list[i])
	}
	slices.SortFunc(groups, order)

	totals := recombined(groups)
	if !divides(s) || len(groups) == 0 {
		return totals, nil
	}
	return totals, groups
}

func group(t *tally) listing.Group {
	g := listing.Group{SizeBand: t.key.band}
	if t.key.classed {
		g.StorageClass = new(t.key.class)
	}
	g.Entries = t.entries
	g.Bytes, g.KnownBytes, g.SizeMissing, g.BytesOverflow = t.bytes.totals(t.entries)
	g.AllocatedBytes, g.KnownAllocatedBytes, g.AllocatedMissing, g.AllocatedOverflow = t.allocated.totals(t.entries)
	g.FolderMarkers = t.markers
	if !t.undated {
		g.Newest = new(time.UnixMicro(t.newest).UTC())
	}
	return g
}

// order orders groups by storage class, none first, then by size band.
func order(a, b listing.Group) int {
	switch {
	case a.StorageClass == nil && b.StorageClass != nil:
		return -1
	case a.StorageClass != nil && b.StorageClass == nil:
		return 1
	case a.StorageClass != nil:
		if c := strings.Compare(*a.StorageClass, *b.StorageClass); c != 0 {
			return c
		}
	}
	return cmp.Compare(a.SizeBand, b.SizeBand)
}

// recombined is the totals of groups by the rules of a target's: counts
// and sums add, a sum is nil when a group's is or it overflows, a known
// sum overflows when a group's does or it does, and Newest is the latest,
// nil when a group's is or there is no group.
func recombined(groups []listing.Group) listing.Totals {
	var bytes, allocated sum
	var t listing.Totals
	for i, g := range groups {
		t.Entries += g.Entries
		t.FolderMarkers += g.FolderMarkers
		bytes.merge(sumOf(g.KnownBytes, g.SizeMissing, g.BytesOverflow))
		allocated.merge(sumOf(g.KnownAllocatedBytes, g.AllocatedMissing, g.AllocatedOverflow))
		switch {
		case i == 0:
			t.Newest = g.Newest
		case g.Newest == nil || t.Newest == nil:
			t.Newest = nil
		case g.Newest.After(*t.Newest):
			t.Newest = g.Newest
		}
	}
	t.Bytes, t.KnownBytes, t.SizeMissing, t.BytesOverflow = bytes.totals(t.Entries)
	t.AllocatedBytes, t.KnownAllocatedBytes, t.AllocatedMissing, t.AllocatedOverflow = allocated.totals(t.Entries)
	if t.Newest != nil {
		t.Newest = new(*t.Newest)
	}
	return t
}
