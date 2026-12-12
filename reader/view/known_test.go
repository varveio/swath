// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"context"
	"fmt"
	"maps"
	"math"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// knownSum is one byte total's known part as the contract states it.
type knownSum struct {
	known    string // show of the known sum
	missing  int64
	overflow bool
}

func (k knownSum) String() string {
	return fmt.Sprintf("{known %s, missing %d, overflow %t}", k.known, k.missing, k.overflow)
}

func sizeKnown(t listing.Totals) knownSum {
	return knownSum{show(t.KnownBytes), t.SizeMissing, t.BytesOverflow}
}

func allocatedKnown(t listing.Totals) knownSum {
	return knownSum{show(t.KnownAllocatedBytes), t.AllocatedMissing, t.AllocatedOverflow}
}

// knownOf is the known part of a sum of values, counted independently
// of the view: the values present add, a missing one is counted, the
// sum is absent once it overflows, and also when there are values and
// none is present.
func knownOf(values []*int64) knownSum {
	var k knownSum
	var s int64
	for _, v := range values {
		switch {
		case v == nil:
			k.missing++
		case k.overflow:
		case s > math.MaxInt64-*v:
			k.overflow = true
		default:
			s += *v
		}
	}
	k.known = fmt.Sprint(s)
	if k.overflow || len(values) > 0 && k.missing == int64(len(values)) {
		k.known = "nil"
	}
	return k
}

// TestSummarizeKnownParts: beside a nil total, a group and the totals
// recombined from groups keep the sum of the sizes known, the number of
// entries without one and whether that sum overflows. A known zero is a
// value, an overflow is not a missing value, and with no size known the
// known sum is nil. Bytes keeps its meaning.
func TestSummarizeKnownParts(t *testing.T) {
	maxInt := ptr[int64](math.MaxInt64)
	rs := []rec{
		{key: "all/1", size: ptr[int64](3), class: ptr("STANDARD")},
		{key: "all/2", size: ptr[int64](0), class: ptr("GLACIER")},
		{key: "all/3", size: ptr[int64](5), class: ptr("STANDARD")},
		{key: "big/1", size: maxInt, class: ptr("STANDARD")},
		{key: "big/2", size: ptr[int64](1), class: ptr("GLACIER")},
		{key: "bignull/1", size: maxInt, class: ptr("STANDARD")},
		{key: "bignull/2", size: ptr[int64](1), class: ptr("STANDARD")},
		{key: "bignull/3", class: ptr("GLACIER")},
		{key: "none/1", class: ptr("STANDARD")},
		{key: "none/2", class: ptr("GLACIER")},
		{key: "one/1", size: ptr[int64](4), class: ptr("STANDARD")},
		{key: "one/2", class: ptr("GLACIER")},
		{key: "zero/1", size: ptr[int64](0), class: ptr("STANDARD")},
		{key: "zero/2", class: ptr("STANDARD")},
	}
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: rs}))

	type want struct {
		key     string
		subtree bool
		entries int64
		bytes   string
		known   knownSum
		groups  map[string]knownSum // by storage class, with the split
	}
	nul := func(n int64) knownSum { return knownSum{"nil", n, false} }
	exact := func(v string) knownSum { return knownSum{v, 0, false} }
	wants := []want{
		{"all/", true, 3, "8", exact("8"), map[string]knownSum{"GLACIER": exact("0"), "STANDARD": exact("8")}},
		{"big/", true, 2, "nil", knownSum{"nil", 0, true}, map[string]knownSum{"GLACIER": exact("1"), "STANDARD": exact(fmt.Sprint(*maxInt))}},
		{"bignull/", true, 3, "nil", knownSum{"nil", 1, true}, map[string]knownSum{"GLACIER": nul(1), "STANDARD": {"nil", 0, true}}},
		{"none/", true, 2, "nil", nul(2), map[string]knownSum{"GLACIER": nul(1), "STANDARD": nul(1)}},
		{"one/", true, 2, "nil", knownSum{"4", 1, false}, map[string]knownSum{"GLACIER": nul(1), "STANDARD": exact("4")}},
		{"zero/", true, 2, "nil", knownSum{"0", 1, false}, map[string]knownSum{"STANDARD": {"0", 1, false}}},
		{"missing/", true, 0, "0", exact("0"), map[string]knownSum{}},
		{"one/2", false, 1, "nil", nul(1), map[string]knownSum{"GLACIER": nul(1)}},
		{"zero/1", false, 1, "0", exact("0"), map[string]knownSum{"STANDARD": exact("0")}},
	}
	var targets []listing.Target
	for _, w := range wants {
		targets = append(targets, listing.Target{Key: []byte(w.key), Subtree: w.subtree})
	}

	for _, split := range []listing.Split{{}, {StorageClass: true}} {
		sums, _, err := inv.Summarize(context.Background(), targets, listing.SummaryOptions{Split: split})
		if err != nil {
			t.Fatal(err)
		}
		for i, w := range wants {
			s := sums[i]
			// An object has no space on disk: its allocated sum is never known.
			alloc := nul(w.entries)
			if w.entries == 0 {
				alloc = exact("0")
			}
			if s.Entries != w.entries || show(s.Bytes) != w.bytes || sizeKnown(s.Totals) != w.known || allocatedKnown(s.Totals) != alloc {
				t.Errorf("%+v %q: totals %s, size %s, allocated %s; want %d entries, %s bytes, size %s, allocated %s",
					split, w.key, showTotals(s.Totals), sizeKnown(s.Totals), allocatedKnown(s.Totals), w.entries, w.bytes, w.known, alloc)
			}
			if !split.StorageClass {
				continue
			}
			got := map[string]knownSum{}
			for _, g := range s.Groups {
				got[*g.StorageClass] = sizeKnown(g.Totals)
				if a := allocatedKnown(g.Totals); a != nul(g.Entries) {
					t.Errorf("%q %s: allocated %s", w.key, *g.StorageClass, a)
				}
			}
			if fmt.Sprint(got) != fmt.Sprint(w.groups) {
				t.Errorf("%q: groups %v, want %v", w.key, got, w.groups)
			}
		}
	}

	// A selection that counts no row of the inventory measures an empty set.
	sums, _, err := inv.Summarize(context.Background(), targets[:1], listing.SummaryOptions{Kinds: []listing.Kind{listing.KindDir}})
	if s := sums[0]; err != nil || s.Entries != 0 || sizeKnown(s.Totals) != exact("0") || allocatedKnown(s.Totals) != exact("0") {
		t.Errorf("no counted kind: %s, size %s, allocated %s, %v", showTotals(s.Totals), sizeKnown(s.Totals), allocatedKnown(s.Totals), err)
	}
}

// TestSummarizeKnownAllocated: a local inventory's space on disk keeps
// its known part as sizes do, a known zero included.
func TestSummarizeKnownAllocated(t *testing.T) {
	file := func(key string, alloc *int64) rec {
		return rec{key: key, kind: "file", size: ptr[int64](1), alloc: alloc, modified: ptr(base)}
	}
	rs := []rec{
		{key: "a/", kind: "dir"},
		file("a/1", ptr[int64](4096)),
		file("a/2", nil),
		file("a/3", ptr[int64](0)),
		{key: "b/", kind: "dir"},
		file("b/1", ptr[int64](math.MaxInt64)),
		file("b/2", ptr[int64](1)),
		{key: "c/", kind: "dir"},
		file("c/1", nil),
	}
	inv := open(t, write(t, fixture{id: reader.LocalV1, rows: rs}))
	targets := []listing.Target{{Key: []byte("a/"), Subtree: true}, {Key: []byte("b/"), Subtree: true}, {Key: []byte("c/"), Subtree: true}}
	sums, _, err := inv.Summarize(context.Background(), targets, listing.SummaryOptions{Split: listing.Split{SizeBounds: []int64{1}}})
	if err != nil {
		t.Fatal(err)
	}
	for i, w := range []struct {
		alloc string
		known knownSum
	}{
		{"nil", knownSum{"4096", 1, false}},
		{"nil", knownSum{"nil", 0, true}},
		{"nil", knownSum{"nil", 1, false}},
	} {
		s := sums[i]
		if show(s.AllocatedBytes) != w.alloc || allocatedKnown(s.Totals) != w.known || len(s.Groups) != 1 || allocatedKnown(s.Groups[0].Totals) != w.known {
			t.Errorf("%s: totals %s, allocated %s, groups %s; want allocated %s, %s", targets[i].Key, showTotals(s.Totals), allocatedKnown(s.Totals), showGroups(s.Groups), w.alloc, w.known)
		}
		if n := fmt.Sprint(s.Entries); sizeKnown(s.Totals) != (knownSum{n, 0, false}) || show(s.Bytes) != n {
			t.Errorf("%s: sizes %s, %s", targets[i].Key, showTotals(s.Totals), sizeKnown(s.Totals))
		}
	}
}

// TestSummarizeKnownPartsMatchTheRecords summarizes every prefix and key
// with each split and checks the known parts of each target's totals and
// of each of its groups against the records alone, and that Bytes and
// AllocatedBytes are the known sums exactly when nothing is missing or
// overflows.
func TestSummarizeKnownPartsMatchTheRecords(t *testing.T) {
	mixed := tree()
	mixed[3].size, mixed[5].alloc, mixed[12].size = nil, nil, ptr[int64](0)
	sparse := objects()
	sparse[2].size, sparse[4].size = nil, nil
	splits := []listing.Split{{}, {StorageClass: true}, {StorageClass: true, SizeBounds: []int64{1, 10, 100}}, {SizeBounds: []int64{1, 2, 3, 4, 5, 6, 7, 8, 9, 10}}}
	for _, c := range []struct {
		id    reader.SchemaID
		rows  []rec
		kinds []listing.Kind
	}{
		{reader.S3ObjectsV1, objects(), nil},
		{reader.S3ObjectsV1, sparse, nil},
		{reader.LocalV1, tree(), nil},
		{reader.LocalV1, mixed, []listing.Kind{listing.KindFile, listing.KindDir}},
		{reader.LocalV1, namesOnly(tree()), nil},
	} {
		isLocal := c.id == reader.LocalV1
		kinds := c.kinds
		if len(kinds) == 0 {
			kinds = []listing.Kind{listing.KindFile, listing.KindObject}
		}
		inv := open(t, write(t, fixture{id: c.id, rows: c.rows}))
		var targets []listing.Target
		for _, p := range scopes(c.rows, isLocal) {
			targets = append(targets, listing.Target{Key: []byte(p), Subtree: true})
		}
		for _, r := range c.rows {
			targets = append(targets, listing.Target{Key: []byte(r.key)})
		}

		for _, split := range splits {
			sums, _, err := inv.Summarize(context.Background(), targets, listing.SummaryOptions{Kinds: c.kinds, Split: split})
			if err != nil || len(sums) != len(targets) {
				t.Fatalf("%s %+v: %d summaries, %v", c.id, split, len(sums), err)
			}
			// check compares totals with the records counted by keep.
			check := func(what string, got listing.Totals, keep func(rec) bool) {
				t.Helper()
				var sizes, allocs []*int64
				for _, r := range c.rows {
					if keep(r) && slices.Contains(kinds, kindOf(r, isLocal)) {
						sizes, allocs = append(sizes, r.size), append(allocs, r.alloc)
						if !isLocal {
							allocs[len(allocs)-1] = nil
						}
					}
				}
				size, alloc := knownOf(sizes), knownOf(allocs)
				whole := func(k knownSum) string {
					if k.missing > 0 || k.overflow {
						return "nil"
					}
					return k.known
				}
				if sizeKnown(got) != size || allocatedKnown(got) != alloc || show(got.Bytes) != whole(size) || show(got.AllocatedBytes) != whole(alloc) {
					t.Fatalf("%s %+v: %s: %s size %s allocated %s; want size %s allocated %s",
						c.id, split, what, showTotals(got), sizeKnown(got), allocatedKnown(got), size, alloc)
				}
			}
			for i, target := range targets {
				key := string(target.Key)
				keep := func(r rec) bool { return r.key == key || target.Subtree && strings.HasPrefix(r.key, key) }
				check(fmt.Sprintf("%q subtree %t", key, target.Subtree), sums[i].Totals, keep)
				for _, g := range sums[i].Groups {
					in := func(r rec) bool {
						class := split.StorageClass && !isLocal && r.class != nil
						if class != (g.StorageClass != nil) || class && *r.class != *g.StorageClass {
							return false
						}
						b := 0
						for _, bound := range split.SizeBounds {
							if r.size != nil && *r.size >= bound {
								b++
							}
						}
						if r.size == nil && len(split.SizeBounds) > 0 {
							b = -1
						}
						return b == g.SizeBand
					}
					check(fmt.Sprintf("%q group %s", key, showGroups([]listing.Group{g})), g.Totals, func(r rec) bool { return keep(r) && in(r) })
				}
			}
		}
	}
}

// Neighboring rows of classes whose names are as long as each other fall
// in their own groups, as a fold counts them row after row.
func TestSummarizeAlternatingClasses(t *testing.T) {
	var rows []rec
	for i := range 8 {
		class := []string{"COLD", "WARM", "WARM", "COLD"}[i%4]
		rows = append(rows, rec{key: fmt.Sprintf("a/%d", i), size: ptr(int64(i * i)), class: ptr(class)})
	}
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: rows}))
	sums, _, err := inv.Summarize(context.Background(), []listing.Target{{Key: []byte("a/"), Subtree: true}}, listing.SummaryOptions{Split: listing.Split{StorageClass: true}})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, g := range sums[0].Groups {
		got[*g.StorageClass] = sizeKnown(g.Totals).known
	}
	if want := map[string]string{"COLD": "74", "WARM": "66"}; !maps.Equal(got, want) {
		t.Fatalf("groups %v, want %v", got, want)
	}
}
