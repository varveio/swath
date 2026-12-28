// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"errors"
	"slices"
	"testing"
	"time"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// externalConformanceRows is the shared tree conformance fixture:
//
//	a                  file, 10 bytes
//	a/                 directory
//	a/known            file, 20 bytes
//	a/unknown          file, size null
//	implicit/child     file, 5 bytes
//	link               hardlink -> a/known
//	symbolic           symlink -> a
//	empty/             directory
//
// Sorted in unsigned byte order by key.
func externalConformanceRows() []rec {
	t1 := base.Add(1 * time.Second)
	t2 := base.Add(2 * time.Second)
	t3 := base.Add(3 * time.Second)
	return []rec{
		{key: "a", kind: "file", size: ptr[int64](10), modified: &t1},
		{key: "a/", kind: "dir", modified: &t1},
		{key: "a/known", kind: "file", size: ptr[int64](20), modified: &t2},
		{key: "a/unknown", kind: "file"},
		{key: "empty/", kind: "dir"},
		{key: "implicit/child", kind: "file", size: ptr[int64](5), modified: &t3},
		{key: "link", kind: "hardlink", size: ptr[int64](0), modified: &t2, extra: map[string]any{"link_target": "a/known"}},
		{key: "symbolic", kind: "symlink", modified: &t1, extra: map[string]any{"link_target": "a"}},
	}
}

// hdfsConformanceRows is the applicable HDFS subset of the conformance
// fixture (every row carries a required modification time; no null-size
// file, implicit parent or hardlink).
func hdfsConformanceRows() []rec {
	t1 := base.Add(1 * time.Second)
	t2 := base.Add(2 * time.Second)
	return []rec{
		{key: "a", kind: "file", size: ptr[int64](10), modified: &t1},
		{key: "a/", kind: "dir", modified: &t1},
		{key: "a/known", kind: "file", size: ptr[int64](20), modified: &t2},
		{key: "empty/", kind: "dir", modified: &t1},
		{key: "symbolic", kind: "symlink", size: ptr[int64](0), modified: &t1, extra: map[string]any{"link_target": "a"}},
	}
}

// TestTreeConformanceExternal exercises the shared tree conformance fixture
// on swath/external-entries/v1 across Lookup, Page, Walk, Scan and Summarize:
//   - 35 known logical bytes, 4 regular files, 1 unsized file
//   - 2 visible links (hardlink with zero bytes and preserved target, symlink)
//   - distinct "a" (file) beside "a/" (directory) across every operation
//   - explicit directory ("empty/", "a/") and implicit parent ("implicit/child")
//   - allocated bytes unavailable (nil)
func TestTreeConformanceExternal(t *testing.T) {
	ctx := t.Context()
	rows := externalConformanceRows()
	inv := open(t, write(t, fixture{id: reader.ExternalV1, rows: rows, pageRows: 2, groupRows: 2}))

	// 1. Lookup: exact-first ("a" vs "a/"), directory fallback ("empty"),
	// implicit parent ("implicit/"), hardlink (zero bytes, target kept, not
	// dereferenced) and symlink (not followed).
	for _, c := range []struct {
		key        string
		state      listing.LookupState
		wantKey    string
		wantKind   listing.Kind
		wantSize   *int64
		wantTarget string
		wantReason error
	}{
		{"a", listing.LookupPresent, "a", listing.KindFile, ptr[int64](10), "", nil},
		{"a/", listing.LookupPresent, "a/", listing.KindDir, nil, "", nil},
		{"a/known", listing.LookupPresent, "a/known", listing.KindFile, ptr[int64](20), "", nil},
		{"a/unknown", listing.LookupPresent, "a/unknown", listing.KindFile, nil, "", nil},
		{"implicit/child", listing.LookupPresent, "implicit/child", listing.KindFile, ptr[int64](5), "", nil},
		{"implicit/", listing.LookupAbsent, "", 0, nil, "", nil},
		{"implicit", listing.LookupAbsent, "", 0, nil, "", nil},
		{"empty/", listing.LookupPresent, "empty/", listing.KindDir, nil, "", nil},
		{"empty", listing.LookupPresent, "empty/", listing.KindDir, nil, "", nil},
		{"link", listing.LookupPresent, "link", listing.KindHardlink, ptr[int64](0), "a/known", nil},
		{"symbolic", listing.LookupPresent, "symbolic", listing.KindSymlink, nil, "a", nil},
		{"symbolic/x", listing.LookupUnknown, "", 0, nil, "", listing.ErrNotDirectory},
		{"link/x", listing.LookupAbsent, "", 0, nil, "", nil},
		{"a/missing", listing.LookupAbsent, "", 0, nil, "", nil},
	} {
		r, err := inv.Lookup(ctx, []byte(c.key))
		if err != nil {
			t.Fatalf("Lookup(%q): unexpected error %v", c.key, err)
		}
		if r.State != c.state {
			t.Fatalf("Lookup(%q): state %v (reason %v), want %v", c.key, r.State, r.Reason, c.state)
		}
		if c.wantReason != nil && !errors.Is(r.Reason, c.wantReason) {
			t.Errorf("Lookup(%q): reason %v, want %v", c.key, r.Reason, c.wantReason)
		}
		if c.state != listing.LookupPresent {
			continue
		}
		e := r.Entry
		if e == nil || string(e.Key) != c.wantKey || e.Kind != c.wantKind {
			t.Fatalf("Lookup(%q): entry %+v, want key %q kind %v", c.key, e, c.wantKey, c.wantKind)
		}
		if (e.Size == nil) != (c.wantSize == nil) || (e.Size != nil && *e.Size != *c.wantSize) {
			t.Errorf("Lookup(%q): size %v, want %v", c.key, e.Size, c.wantSize)
		}
		if string(e.LinkTarget) != c.wantTarget {
			t.Errorf("Lookup(%q): LinkTarget %q, want %q", c.key, e.LinkTarget, c.wantTarget)
		}
		if e.AllocatedBytes != nil || e.Device != nil || e.Inode != nil || e.Links != nil || e.StorageClass != nil {
			t.Errorf("Lookup(%q): unexpected local/object metadata on tree entry: %+v", c.key, e)
		}
	}

	// 2. Page: both "a" and "a/" survive pagination at Limit 1, 2, 100;
	// "implicit/" appears as a KindDir child; "implicit/" itself pages with
	// Self == nil and child "implicit/child"; "empty/" pages with Self and no
	// children.
	wantRoot := []child{
		{"a", listing.KindFile},
		{"a/", listing.KindDir},
		{"empty/", listing.KindDir},
		{"implicit/", listing.KindDir},
		{"link", listing.KindHardlink},
		{"symbolic", listing.KindSymlink},
	}
	for _, limit := range []int{1, 2, 3, 100} {
		self, got := level(t, inv, "", limit)
		if self != nil {
			t.Fatalf("Page root by %d: unexpected Self %+v", limit, self)
		}
		if len(got) != len(wantRoot) {
			t.Fatalf("Page root by %d: got %d entries %+v, want %d", limit, len(got), got, len(wantRoot))
		}
		for i, w := range wantRoot {
			if string(got[i].Key) != w.key || got[i].Kind != w.kind {
				t.Errorf("Page root by %d[%d]: got {%q, %v}, want {%q, %v}", limit, i, got[i].Key, got[i].Kind, w.key, w.kind)
			}
		}
		if got[4].Size == nil || *got[4].Size != 0 || string(got[4].LinkTarget) != "a/known" {
			t.Errorf("Page root by %d hardlink: %+v", limit, got[4])
		}
		if string(got[5].LinkTarget) != "a" {
			t.Errorf("Page root by %d symlink: %+v", limit, got[5])
		}
	}

	// Level "a/" has Self "a/" and children "a/known", "a/unknown" (NOT file "a").
	for _, limit := range []int{1, 10} {
		self, got := level(t, inv, "a/", limit)
		if self == nil || string(self.Key) != "a/" || self.Kind != listing.KindDir {
			t.Fatalf("Page a/ by %d: Self %+v", limit, self)
		}
		if len(got) != 2 || string(got[0].Key) != "a/known" || *got[0].Size != 20 || string(got[1].Key) != "a/unknown" || got[1].Size != nil {
			t.Fatalf("Page a/ by %d: entries %+v", limit, got)
		}
	}

	// Level "implicit/" has Self nil and child "implicit/child".
	self, got := level(t, inv, "implicit/", 1)
	if self != nil || len(got) != 1 || string(got[0].Key) != "implicit/child" || got[0].Kind != listing.KindFile || *got[0].Size != 5 {
		t.Fatalf("Page implicit/: Self=%+v entries=%+v", self, got)
	}

	// Level "empty/" has Self "empty/" and no children.
	self, got = level(t, inv, "empty/", 10)
	if self == nil || string(self.Key) != "empty/" || self.Kind != listing.KindDir || len(got) != 0 {
		t.Fatalf("Page empty/: Self=%+v entries=%+v", self, got)
	}

	// Missing directory and non-directory prefixes.
	if _, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte("missing/"), Limit: 10}); !errors.Is(err, listing.ErrNotFound) {
		t.Errorf("Page(missing/): %v, want ErrNotFound", err)
	}
	for _, p := range []string{"symbolic/", "link/"} {
		if _, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte(p), Limit: 10}); !errors.Is(err, listing.ErrNotDirectory) {
			t.Errorf("Page(%q): %v, want ErrNotDirectory", p, err)
		}
	}
	if _, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte("a"), Limit: 10}); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Errorf("Page(a): %v, want ErrInvalidRequest", err)
	}

	// 3. Walk (serial, parallel, concurrent emit) and Scan: all 8 rows with
	// distinct "a" and "a/", 2 visible links, and scoped subtrees.
	wantKeys := []string{"a", "a/", "a/known", "a/unknown", "empty/", "implicit/child", "link", "symbolic"}
	for _, req := range []listing.WalkRequest{
		{Workers: 1},
		{Workers: 4},
		{Workers: 4, ConcurrentEmit: true},
	} {
		w, sum, err := walk(t, inv, req)
		if err != nil || !sum.Complete || sum.Entries != 8 {
			t.Fatalf("Walk(%+v): sum=%+v err=%v", req, sum, err)
		}
		gotKeys := make([]string, len(w.entries))
		links := 0
		for i, e := range w.entries {
			gotKeys[i] = string(e.Key)
			if e.Kind == listing.KindHardlink || e.Kind == listing.KindSymlink {
				links++
			}
		}
		slices.Sort(gotKeys)
		if !slices.Equal(gotKeys, wantKeys) || links != 2 {
			t.Fatalf("Walk(%+v): keys=%q links=%d, want %q and 2", req, gotKeys, links, wantKeys)
		}
	}
	// Subtree walk of "a/" must NOT include file "a".
	wa, sumA, err := walk(t, inv, listing.WalkRequest{Prefix: []byte("a/"), Workers: 1})
	if err != nil || !sumA.Complete || len(wa.entries) != 3 ||
		string(wa.entries[0].Key) != "a/" || string(wa.entries[1].Key) != "a/known" || string(wa.entries[2].Key) != "a/unknown" {
		t.Fatalf("Walk(a/): %+v %+v %v", wa.entries, sumA, err)
	}
	// Subtree walk of "implicit/" and "empty/".
	wi, _, err := walk(t, inv, listing.WalkRequest{Prefix: []byte("implicit/"), Workers: 1})
	if err != nil || len(wi.entries) != 1 || string(wi.entries[0].Key) != "implicit/child" {
		t.Fatalf("Walk(implicit/): %+v %v", wi.entries, err)
	}
	we, _, err := walk(t, inv, listing.WalkRequest{Prefix: []byte("empty/"), Workers: 1})
	if err != nil || len(we.entries) != 1 || string(we.entries[0].Key) != "empty/" {
		t.Fatalf("Walk(empty/): %+v %v", we.entries, err)
	}

	// Scan across the whole tree by 1 entry per page.
	var scanned []string
	var after []byte
	for {
		p, err := inv.Scan(ctx, listing.ScanRequest{After: after, Limit: 1})
		if err != nil {
			t.Fatalf("Scan(after=%q): %v", after, err)
		}
		for _, e := range p.Entries {
			scanned = append(scanned, string(e.Key))
		}
		if len(p.Next) == 0 {
			break
		}
		after = p.Next
	}
	if !slices.Equal(scanned, wantKeys) {
		t.Fatalf("Scan: %q, want %q", scanned, wantKeys)
	}

	// 4. Summarize: exact expected totals across root, subtrees and exact keys.
	targets := []listing.Target{
		{Subtree: true},                           // 0: root
		{Key: []byte("a")},                        // 1: file "a" exact (NOT "a/" descendants!)
		{Key: []byte("a/"), Subtree: true},        // 2: subtree "a/"
		{Key: []byte("implicit/"), Subtree: true}, // 3: implicit folder subtree
		{Key: []byte("empty/"), Subtree: true},    // 4: empty explicit folder
		{Key: []byte("link")},                     // 5: hardlink exact
		{Key: []byte("a/")},                       // 6: directory "a/" exact
	}
	sums, _, err := inv.Summarize(ctx, targets, listing.SummaryOptions{})
	if err != nil {
		t.Fatalf("Summarize: %v", err)
	}

	checkTotals := func(name string, got listing.TargetSummary, state listing.LookupState, entries int64, bytesVal, knownVal *int64, sizeMissing int64, allocNil bool, allocMissing int64) {
		t.Helper()
		eq := func(a, b *int64) bool { return a == nil && b == nil || a != nil && b != nil && *a == *b }
		if got.State != state || !got.Complete {
			t.Errorf("%s: state=%v complete=%t, want %v true", name, got.State, got.Complete, state)
		}
		if got.Entries != entries || !eq(got.Bytes, bytesVal) || !eq(got.KnownBytes, knownVal) || got.SizeMissing != sizeMissing {
			t.Errorf("%s: entries=%d bytes=%v known=%v sizeMissing=%d, want %d %v %v %d",
				name, got.Entries, got.Bytes, got.KnownBytes, got.SizeMissing, entries, bytesVal, knownVal, sizeMissing)
		}
		if (got.AllocatedBytes == nil) != allocNil || (got.KnownAllocatedBytes == nil) != allocNil || got.AllocatedMissing != allocMissing {
			t.Errorf("%s: alloc=%v knownAlloc=%v allocMissing=%d, want nil=%t missing=%d",
				name, got.AllocatedBytes, got.KnownAllocatedBytes, got.AllocatedMissing, allocNil, allocMissing)
		}
		if got.FolderMarkers != 0 {
			t.Errorf("%s: FolderMarkers=%d, want 0", name, got.FolderMarkers)
		}
	}

	// Root: 35 known logical bytes, 4 regular files, 1 unsized file, alloc unavailable.
	checkTotals("root", sums[0], listing.LookupUnknown, 4, nil, ptr[int64](35), 1, true, 4)
	// Exact file "a": 1 file, 10 bytes (must NOT include "a/" descendants!).
	checkTotals("exact a", sums[1], listing.LookupPresent, 1, ptr[int64](10), ptr[int64](10), 0, true, 1)
	if sums[1].Self == nil || string(sums[1].Self.Key) != "a" || sums[1].Self.Kind != listing.KindFile {
		t.Errorf("exact a Self: %+v", sums[1].Self)
	}
	// Subtree "a/": 2 files (a/known 20 + a/unknown nil), 20 known bytes, 1 unsized.
	checkTotals("subtree a/", sums[2], listing.LookupPresent, 2, nil, ptr[int64](20), 1, true, 2)
	if sums[2].Self == nil || string(sums[2].Self.Key) != "a/" || sums[2].Self.Kind != listing.KindDir {
		t.Errorf("subtree a/ Self: %+v", sums[2].Self)
	}
	// Subtree "implicit/": 1 file, 5 bytes, State absent (no explicit row).
	checkTotals("subtree implicit/", sums[3], listing.LookupAbsent, 1, ptr[int64](5), ptr[int64](5), 0, true, 1)
	// Subtree "empty/": 0 files, 0 bytes, allocated still nil on EntryTree.
	checkTotals("subtree empty/", sums[4], listing.LookupPresent, 0, ptr[int64](0), ptr[int64](0), 0, true, 0)
	// Exact hardlink "link": 0 regular files, State present with KindHardlink, allocated nil.
	checkTotals("exact link", sums[5], listing.LookupPresent, 0, ptr[int64](0), ptr[int64](0), 0, true, 0)
	if sums[5].Self == nil || sums[5].Self.Kind != listing.KindHardlink || *sums[5].Self.Size != 0 || string(sums[5].Self.LinkTarget) != "a/known" {
		t.Errorf("exact link Self: %+v", sums[5].Self)
	}
	// Exact directory "a/": 0 regular files, State present with KindDir, allocated nil.
	checkTotals("exact a/", sums[6], listing.LookupPresent, 0, ptr[int64](0), ptr[int64](0), 0, true, 0)

	// Non-counted kind on EntryTree also leaves allocated totals nil.
	noneSum, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{Kinds: []listing.Kind{listing.KindUnknown}})
	if err != nil || noneSum[0].Entries != 0 || noneSum[0].AllocatedBytes != nil || noneSum[0].KnownAllocatedBytes != nil {
		t.Errorf("non-counted kind on ExternalV1: %+v, %v", noneSum, err)
	}

	// Explicitly selecting links: 2 visible links ("link", "symbolic");
	// selecting hardlink alone yields 1 entry and 0 bytes.
	linkSums, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{
		Kinds: []listing.Kind{listing.KindHardlink, listing.KindSymlink},
	})
	if err != nil || linkSums[0].Entries != 2 {
		t.Fatalf("Summarize links: %+v %v, want 2 entries", linkSums, err)
	}
	hlSums, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}, {Key: []byte("link")}}, listing.SummaryOptions{
		Kinds: []listing.Kind{listing.KindHardlink},
	})
	if err != nil || hlSums[0].Entries != 1 || hlSums[0].Bytes == nil || *hlSums[0].Bytes != 0 ||
		hlSums[1].Entries != 1 || hlSums[1].Bytes == nil || *hlSums[1].Bytes != 0 {
		t.Fatalf("Summarize hardlink: %+v %v, want 1 entry with 0 bytes", hlSums, err)
	}

	// Hardlink row whose size column was left null or non-zero in Parquet still
	// reports 0 logical bytes and never dereferences its target.
	hlNull := open(t, write(t, fixture{id: reader.ExternalV1, rows: []rec{
		{key: "a/known", kind: "file", size: ptr[int64](20)},
		{key: "h1", kind: "hardlink", extra: map[string]any{"link_target": "a/known"}},
		{key: "h2", kind: "hardlink", size: ptr[int64](20), extra: map[string]any{"link_target": "a/known"}},
	}}))
	for _, key := range []string{"h1", "h2"} {
		r, err := hlNull.Lookup(ctx, []byte(key))
		if err != nil || r.Entry == nil || r.Entry.Kind != listing.KindHardlink || r.Entry.Size == nil || *r.Entry.Size != 0 || string(r.Entry.LinkTarget) != "a/known" {
			t.Errorf("hardlink %q lookup = %+v, %v; want Size=0 LinkTarget=a/known", key, r.Entry, err)
		}
	}
	hs, _, err := hlNull.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{Kinds: []listing.Kind{listing.KindHardlink}})
	if err != nil || hs[0].Entries != 2 || hs[0].Bytes == nil || *hs[0].Bytes != 0 || hs[0].SizeMissing != 0 {
		t.Errorf("hardlink summary = %+v, %v; want 2 entries, 0 bytes, 0 missing", hs, err)
	}

	// Size-band split on ExternalV1: unsized file falls in band -1, sized files
	// fall in their bands (5 -> band 0, 10 -> band 1, 20 -> band 2), and
	// StorageClass is always nil.
	splitSums, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{
		Split: listing.Split{StorageClass: true, SizeBounds: []int64{10, 20}},
	})
	if err != nil || len(splitSums[0].Groups) != 4 {
		t.Fatalf("split summarize = %+v, %v; want 4 groups (-1, 0, 1, 2)", splitSums, err)
	}
	wantBands := []struct {
		band    int
		entries int64
		bytes   *int64
		missing int64
	}{
		{-1, 1, nil, 1},
		{0, 1, ptr[int64](5), 0},
		{1, 1, ptr[int64](10), 0},
		{2, 1, ptr[int64](20), 0},
	}
	for i, w := range wantBands {
		g := splitSums[0].Groups[i]
		eq := func(a, b *int64) bool { return a == nil && b == nil || a != nil && b != nil && *a == *b }
		if g.StorageClass != nil || g.SizeBand != w.band || g.Entries != w.entries || !eq(g.Bytes, w.bytes) || g.SizeMissing != w.missing {
			t.Errorf("split group[%d] = %+v, want %+v", i, g, w)
		}
	}

	// ExternalV1 "other" kind is visible, not counted as a regular file, and
	// counted only when KindOther is requested.
	otherInv := open(t, write(t, fixture{id: reader.ExternalV1, rows: []rec{
		{key: "dev0", kind: "other", size: ptr[int64](0)},
		{key: "reg", kind: "file", size: ptr[int64](7)},
	}}))
	if r, err := otherInv.Lookup(ctx, []byte("dev0")); err != nil || r.State != listing.LookupPresent || r.Entry.Kind != listing.KindOther {
		t.Errorf("Lookup(dev0) = %+v, %v; want KindOther", r, err)
	}
	defSum, _, err := otherInv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{})
	if err != nil || defSum[0].Entries != 1 || *defSum[0].Bytes != 7 {
		t.Errorf("default summarize with other = %+v, %v", defSum, err)
	}
	othSum, _, err := otherInv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{Kinds: []listing.Kind{listing.KindOther}})
	if err != nil || othSum[0].Entries != 1 || *othSum[0].Bytes != 0 {
		t.Errorf("KindOther summarize = %+v, %v", othSum, err)
	}
}

// TestTreeConformanceHDFS exercises the applicable conformance subset on
// swath/hdfs-entries/v1: Lookup, Page, Walk, Scan, Summarize (including
// required last_modified and OmitNewest).
func TestTreeConformanceHDFS(t *testing.T) {
	ctx := t.Context()
	rows := hdfsConformanceRows()
	inv := open(t, write(t, fixture{id: reader.HDFSEntriesV1, rows: rows, pageRows: 2, groupRows: 2}))

	// Lookup distinct "a" vs "a/", fallback "empty" -> "empty/", symlink.
	if r, err := inv.Lookup(ctx, []byte("a")); err != nil || r.State != listing.LookupPresent || r.Entry.Kind != listing.KindFile || *r.Entry.Size != 10 {
		t.Fatalf("HDFS Lookup(a) = %+v, %v", r, err)
	}
	if r, err := inv.Lookup(ctx, []byte("a/")); err != nil || r.State != listing.LookupPresent || r.Entry.Kind != listing.KindDir || r.Entry.Size != nil {
		t.Fatalf("HDFS Lookup(a/) = %+v, %v", r, err)
	}
	if r, err := inv.Lookup(ctx, []byte("empty")); err != nil || r.State != listing.LookupPresent || string(r.Entry.Key) != "empty/" || r.Entry.Kind != listing.KindDir {
		t.Fatalf("HDFS Lookup(empty) = %+v, %v", r, err)
	}
	if r, err := inv.Lookup(ctx, []byte("symbolic")); err != nil || r.State != listing.LookupPresent || r.Entry.Kind != listing.KindSymlink || string(r.Entry.LinkTarget) != "a" {
		t.Fatalf("HDFS Lookup(symbolic) = %+v, %v", r, err)
	}

	// Page root by 1.
	self, got := level(t, inv, "", 1)
	want := []child{{"a", listing.KindFile}, {"a/", listing.KindDir}, {"empty/", listing.KindDir}, {"symbolic", listing.KindSymlink}}
	if self != nil || len(got) != len(want) {
		t.Fatalf("HDFS Page root: self=%+v got=%+v", self, got)
	}
	for i, w := range want {
		if string(got[i].Key) != w.key || got[i].Kind != w.kind {
			t.Errorf("HDFS Page root[%d]: got {%q, %v}, want {%q, %v}", i, got[i].Key, got[i].Kind, w.key, w.kind)
		}
	}

	// Summarize root, exact "a", subtree "a/", subtree "empty/".
	sums, _, err := inv.Summarize(ctx, []listing.Target{
		{Subtree: true},
		{Key: []byte("a")},
		{Key: []byte("a/"), Subtree: true},
		{Key: []byte("empty/"), Subtree: true},
	}, listing.SummaryOptions{})
	if err != nil {
		t.Fatalf("HDFS Summarize: %v", err)
	}
	if sums[0].Entries != 2 || sums[0].Bytes == nil || *sums[0].Bytes != 30 || sums[0].AllocatedBytes != nil || sums[0].AllocatedMissing != 2 || sums[0].Newest == nil || !sums[0].Newest.Equal(base.Add(2*time.Second)) {
		t.Errorf("HDFS root summary: %+v", sums[0])
	}
	if sums[1].Entries != 1 || sums[1].Bytes == nil || *sums[1].Bytes != 10 {
		t.Errorf("HDFS exact a summary: %+v", sums[1])
	}
	if sums[2].Entries != 1 || sums[2].Bytes == nil || *sums[2].Bytes != 20 {
		t.Errorf("HDFS subtree a/ summary: %+v", sums[2])
	}
	if sums[3].Entries != 0 || sums[3].Bytes == nil || *sums[3].Bytes != 0 || sums[3].AllocatedBytes != nil || sums[3].KnownAllocatedBytes != nil {
		t.Errorf("HDFS subtree empty/ summary: %+v", sums[3])
	}

	// OmitNewest leaves Newest nil on HDFS.
	omitSums, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{OmitNewest: true})
	if err != nil || omitSums[0].Entries != 2 || *omitSums[0].Bytes != 30 || omitSums[0].Newest != nil {
		t.Errorf("HDFS OmitNewest: %+v %v", omitSums, err)
	}

	// Walk emits all 5 rows.
	w, ws, err := walk(t, inv, listing.WalkRequest{Workers: 2})
	if err != nil || !ws.Complete || len(w.entries) != 5 {
		t.Fatalf("HDFS Walk: %+v %+v %v", w.entries, ws, err)
	}

	// Required last_modified on HDFSEntriesV1: a malformed part with a null
	// last_modified fails Lookup and Summarize, but OmitNewest skips reading it.
	bad := open(t, write(t, fixture{id: reader.ExternalV1, rows: []rec{{key: "a", kind: "file", size: ptr[int64](1)}}}))
	hdfsSpec, _ := reader.Schema(reader.HDFSEntriesV1)
	bad.rows = shapeOf(hdfsSpec)
	for _, err := range []error{
		second(bad.Lookup(ctx, []byte("a"))),
		third(bad.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{})),
	} {
		var fault *reader.SemanticError
		if !errors.Is(err, reader.ErrRow) || !errors.As(err, &fault) || fault.Column != "last_modified" {
			t.Errorf("HDFS null required last_modified: got %v, want ErrRow on last_modified", err)
		}
	}
	if s, _, err := bad.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{OmitNewest: true}); err != nil || s[0].Entries != 1 || s[0].Newest != nil {
		t.Errorf("HDFS OmitNewest with null last_modified: %+v, %v", s, err)
	}
}

// TestTreeEvidenceAndGaps verifies unreadable-dir and partial coverage
// evidence on EntryTree schemas without treating them as local filesystems
// with mount boundaries (UnlocatedOtherDevice stays false).
func TestTreeEvidenceAndGaps(t *testing.T) {
	ctx := t.Context()

	// 1. Located unreadable directory on HDFS: gaps report the unread dir,
	// Lookup under it is unknown with ErrAuth, Walk hands it on as Unread,
	// and UnlocatedOtherDevice is false.
	extLocated := coverage(extension(reader.HDFSEntriesV1), map[string]any{
		"complete":        false,
		"unreadable":      1,
		"unread_recorded": true,
		"unread":          []map[string]any{{"key_base64": []byte("secret/"), "reason": "permission_denied"}},
	})
	hdfsLocated := open(t, write(t, fixture{id: reader.HDFSEntriesV1, ext: extLocated, rows: hdfsConformanceRows()}))
	g, err := hdfsLocated.Gaps([]byte("secret/"), true)
	if err != nil || g.Unlocated || g.UnlocatedOtherDevice || len(g.Unread) != 1 ||
		!bytes.Equal(g.Unread[0].Key, []byte("secret/")) || !errors.Is(g.Unread[0].Reason, listing.ErrAuth) {
		t.Fatalf("HDFS located gaps = %+v, %v", g, err)
	}
	if r, err := hdfsLocated.Lookup(ctx, []byte("secret/file")); err != nil || r.State != listing.LookupUnknown || !errors.Is(r.Reason, listing.ErrAuth) {
		t.Errorf("HDFS Lookup(secret/file) = %+v, %v; want LookupUnknown/ErrAuth", r, err)
	}
	if r, err := hdfsLocated.Lookup(ctx, []byte("a/missing")); err != nil || r.State != listing.LookupAbsent {
		t.Errorf("HDFS Lookup(a/missing) = %+v, %v; want LookupAbsent", r, err)
	}
	w, ws, err := walk(t, hdfsLocated, listing.WalkRequest{Prefix: []byte("secret/"), Workers: 1})
	if err != nil || ws.Complete || len(w.unread) != 1 || !bytes.Equal(w.unread[0].Key, []byte("secret/")) || !errors.Is(w.unread[0].Reason, listing.ErrAuth) {
		t.Errorf("HDFS Walk(secret/) = unread %+v, sum %+v, err %v", w.unread, ws, err)
	}
	sums, _, err := hdfsLocated.Summarize(ctx, []listing.Target{
		{Key: []byte("a/"), Subtree: true},
		{Key: []byte("secret/"), Subtree: true},
	}, listing.SummaryOptions{})
	if err != nil || !sums[0].Complete || sums[1].Complete {
		t.Errorf("HDFS Summarize completeness: a/=%t secret/=%t, err=%v", sums[0].Complete, sums[1].Complete, err)
	}

	// 2. Unlocated partial coverage on ExternalV1: Unlocated is true,
	// UnlocatedOtherDevice is false.
	extPartial := coverage(extension(reader.ExternalV1), map[string]any{
		"complete":   false,
		"unreadable": 2,
	})
	partial := open(t, write(t, fixture{id: reader.ExternalV1, ext: extPartial, rows: externalConformanceRows()}))
	gp, err := partial.Gaps(nil, true)
	if err != nil || !gp.Unlocated || gp.UnlocatedOtherDevice {
		t.Errorf("External partial gaps = %+v, %v; want Unlocated=true UnlocatedOtherDevice=false", gp, err)
	}
	if ev := partial.evidence(); ev.Unlocated == nil || *ev.Unlocated != 2 {
		t.Errorf("External partial Unlocated = %v, want 2", ev.Unlocated)
	}

	// 3. Mount-boundary guard: EntryTree never sets UnlocatedOtherDevice,
	// even if a manifest carries unread_truncated with unreadable=0 or an
	// unrecorded one_file_system filter.
	for _, id := range []reader.SchemaID{reader.HDFSEntriesV1, reader.ExternalV1} {
		rows := externalConformanceRows()
		if id == reader.HDFSEntriesV1 {
			rows = hdfsConformanceRows()
		}
		for _, tc := range []struct {
			name string
			set  map[string]any
		}{
			{"unread_truncated/0", map[string]any{
				"unread_recorded":  true,
				"unread_truncated": true,
				"unreadable":       0,
			}},
			{"one_file_system", map[string]any{
				"filters": []any{map[string]any{"filter": "one_file_system"}},
			}},
		} {
			extCase := coverage(extension(id), tc.set)
			inv := open(t, write(t, fixture{id: id, ext: extCase, rows: rows}))
			gt, err := inv.Gaps(nil, true)
			if err != nil || gt.UnlocatedOtherDevice {
				t.Errorf("%s %s gaps = %+v, %v; want UnlocatedOtherDevice=false", id, tc.name, gt, err)
			}
		}
	}

	// 4. ExternalV1 with origin (as swath import listing writes): proves no
	// absence, yet still serves present entries and totals cleanly.
	extOrigin := extension(reader.ExternalV1)
	extOrigin["origin"] = map[string]any{"kind": "listing", "format": "tsv"}
	imported := open(t, write(t, fixture{id: reader.ExternalV1, ext: extOrigin, rows: externalConformanceRows()}))
	if r, err := imported.Lookup(ctx, []byte("missing")); err != nil || r.State != listing.LookupUnknown {
		t.Errorf("External with origin Lookup(missing) = %+v, %v; want LookupUnknown", r, err)
	}
	if r, err := imported.Lookup(ctx, []byte("a")); err != nil || r.State != listing.LookupPresent || *r.Entry.Size != 10 {
		t.Errorf("External with origin Lookup(a) = %+v, %v; want present", r, err)
	}
	impSums, _, err := imported.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{})
	if err != nil || impSums[0].Complete || impSums[0].Entries != 4 || impSums[0].KnownBytes == nil || *impSums[0].KnownBytes != 35 || impSums[0].SizeMissing != 1 {
		t.Errorf("External with origin Summarize = %+v, %v", impSums, err)
	}
}

// TestTreeNonDirectoryPrefixScope covers an ExternalV1 dataset written with a
// non-directory scope prefix (such as swath import listing --prefix report)
// holding "report.csv" and "reports/data": the scope prefix itself traverses
// the whole scope across Page, Scan, Walk, Summarize and Gaps, while "" is
// ErrOutOfScope and other non-directory prefixes are ErrInvalidRequest.
func TestTreeNonDirectoryPrefixScope(t *testing.T) {
	ctx := t.Context()
	ext := extension(reader.ExternalV1)
	ext["scope"] = map[string]any{"kind": "prefix", "prefix": "report"}
	rows := []rec{
		{key: "report.csv", kind: "file", size: ptr[int64](10)},
		{key: "reports/data", kind: "file", size: ptr[int64](20)},
	}
	inv := open(t, write(t, fixture{id: reader.ExternalV1, ext: ext, rows: rows, pageRows: 1}))

	// Scope boundary and non-directory prefix validation.
	if _, err := inv.Page(ctx, listing.PageRequest{Prefix: nil, Limit: 10}); !errors.Is(err, listing.ErrOutOfScope) {
		t.Errorf("Page(root) = %v, want ErrOutOfScope", err)
	}
	if _, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte("reports"), Limit: 10}); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Errorf("Page(reports) = %v, want ErrInvalidRequest", err)
	}
	if _, err := inv.Walk(ctx, listing.WalkRequest{Prefix: []byte("reports")}, func(listing.WalkBatch) error { return nil }); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Errorf("Walk(reports) = %v, want ErrInvalidRequest", err)
	}

	// Page("report") yields "report.csv" (file) and "reports/" (implicit dir),
	// surviving pagination at Limit 1 and Limit 10.
	wantRoot := []child{
		{"report.csv", listing.KindFile},
		{"reports/", listing.KindDir},
	}
	for _, limit := range []int{1, 10} {
		self, got := level(t, inv, "report", limit)
		if self != nil || len(got) != len(wantRoot) {
			t.Fatalf("Page(report) by %d: self=%+v got=%+v", limit, self, got)
		}
		for i, w := range wantRoot {
			if string(got[i].Key) != w.key || got[i].Kind != w.kind {
				t.Errorf("Page(report) by %d[%d]: got {%q, %v}, want {%q, %v}", limit, i, got[i].Key, got[i].Kind, w.key, w.kind)
			}
		}
	}
	// Page("reports/") descends into the implicit folder cleanly.
	if self, got := level(t, inv, "reports/", 10); self != nil || len(got) != 1 || string(got[0].Key) != "reports/data" {
		t.Fatalf("Page(reports/): self=%+v got=%+v", self, got)
	}

	// Scan("report") by 1 entry per page yields both keys in order.
	var scanned []string
	var after []byte
	for {
		p, err := inv.Scan(ctx, listing.ScanRequest{Prefix: []byte("report"), After: after, Limit: 1})
		if err != nil {
			t.Fatalf("Scan(report, after=%q): %v", after, err)
		}
		for _, e := range p.Entries {
			scanned = append(scanned, string(e.Key))
		}
		if len(p.Next) == 0 {
			break
		}
		after = p.Next
	}
	if !slices.Equal(scanned, []string{"report.csv", "reports/data"}) {
		t.Fatalf("Scan(report) = %q, want [report.csv reports/data]", scanned)
	}

	// Walk("report") emits both rows and reports Complete.
	w, ws, err := walk(t, inv, listing.WalkRequest{Prefix: []byte("report"), Workers: 2})
	if err != nil || !ws.Complete || len(w.entries) != 2 {
		t.Fatalf("Walk(report): entries=%+v sum=%+v err=%v", w.entries, ws, err)
	}

	// Summarize covers the scope subtree "report", child subtree "reports/",
	// exact file "report.csv", and an out-of-scope target (with nil alloc).
	sums, _, err := inv.Summarize(ctx, []listing.Target{
		{Key: []byte("report"), Subtree: true},
		{Key: []byte("reports/"), Subtree: true},
		{Key: []byte("report.csv")},
		{Key: []byte("other")},
	}, listing.SummaryOptions{})
	if err != nil {
		t.Fatalf("Summarize: %v", err)
	}
	if sums[0].Entries != 2 || sums[0].Bytes == nil || *sums[0].Bytes != 30 || sums[0].AllocatedBytes != nil || !sums[0].Complete {
		t.Errorf("Summarize(report subtree) = %+v", sums[0])
	}
	if sums[1].Entries != 1 || sums[1].Bytes == nil || *sums[1].Bytes != 20 || sums[1].AllocatedBytes != nil || !sums[1].Complete {
		t.Errorf("Summarize(reports/ subtree) = %+v", sums[1])
	}
	if sums[2].Entries != 1 || sums[2].Bytes == nil || *sums[2].Bytes != 10 || sums[2].AllocatedBytes != nil || !sums[2].Complete {
		t.Errorf("Summarize(report.csv) = %+v", sums[2])
	}
	if sums[3].State != listing.LookupUnknown || !errors.Is(sums[3].Reason, listing.ErrOutOfScope) || sums[3].Entries != 0 || sums[3].AllocatedBytes != nil || sums[3].KnownAllocatedBytes != nil {
		t.Errorf("Summarize(other out-of-scope) = %+v", sums[3])
	}

	// Gaps("report", true) works cleanly.
	if g, err := inv.Gaps([]byte("report"), true); err != nil || g.Unlocated || g.UnlocatedOtherDevice || len(g.Unread) != 0 {
		t.Errorf("Gaps(report) = %+v, %v", g, err)
	}

	// Empty dataset with non-directory prefix scope "report": Page, Scan and
	// Walk return empty without misclassifying "report" as a missing directory.
	emptyInv := open(t, write(t, fixture{id: reader.ExternalV1, ext: ext}))
	if p, err := emptyInv.Page(ctx, listing.PageRequest{Prefix: []byte("report"), Limit: 10}); err != nil || len(p.Entries) != 0 || p.Self != nil {
		t.Errorf("empty Page(report) = %+v, %v", p, err)
	}
	if p, err := emptyInv.Scan(ctx, listing.ScanRequest{Prefix: []byte("report"), Limit: 10}); err != nil || len(p.Entries) != 0 {
		t.Errorf("empty Scan(report) = %+v, %v", p, err)
	}
	if w, ws, err := walk(t, emptyInv, listing.WalkRequest{Prefix: []byte("report"), Workers: 1}); err != nil || !ws.Complete || len(w.entries) != 0 {
		t.Errorf("empty Walk(report) = %+v %+v %v", w.entries, ws, err)
	}
}
