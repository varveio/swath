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

func TestTreeConformanceExternal(t *testing.T) {
	ctx := t.Context()
	inv := open(t, write(t, fixture{id: reader.ExternalV1, rows: externalConformanceRows(), pageRows: 2, groupRows: 2}))

	wantAll := []string{
		"a file",
		"a/ dir",
		"a/known file",
		"a/unknown file",
		"empty/ dir",
		"implicit/child file",
		"link hardlink",
		"symbolic symlink",
	}

	t.Run("Lookup", func(t *testing.T) {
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
			if !equalInt64(e.Size, c.wantSize) {
				t.Errorf("Lookup(%q): size %v, want %v", c.key, e.Size, c.wantSize)
			}
			if string(e.LinkTarget) != c.wantTarget {
				t.Errorf("Lookup(%q): LinkTarget %q, want %q", c.key, e.LinkTarget, c.wantTarget)
			}
			if e.AllocatedBytes != nil || e.Device != nil || e.Inode != nil || e.Links != nil || e.StorageClass != nil {
				t.Errorf("Lookup(%q): unexpected local/object metadata on tree entry: %+v", c.key, e)
			}
		}
	})

	t.Run("Page", func(t *testing.T) {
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
			if self != nil || len(got) != len(wantRoot) {
				t.Fatalf("Page root by %d: self=%+v got=%+v", limit, self, got)
			}
			for i, w := range wantRoot {
				if string(got[i].Key) != w.key || got[i].Kind != w.kind {
					t.Errorf("Page root by %d[%d]: got {%q, %v}, want {%q, %v}", limit, i, got[i].Key, got[i].Kind, w.key, w.kind)
				}
			}
			if !equalInt64(got[4].Size, ptr[int64](0)) || string(got[4].LinkTarget) != "a/known" {
				t.Errorf("Page root by %d hardlink: %+v", limit, got[4])
			}
			if string(got[5].LinkTarget) != "a" {
				t.Errorf("Page root by %d symlink: %+v", limit, got[5])
			}
		}

		for _, limit := range []int{1, 10} {
			self, got := level(t, inv, "a/", limit)
			if self == nil || string(self.Key) != "a/" || self.Kind != listing.KindDir {
				t.Fatalf("Page a/ by %d: Self %+v", limit, self)
			}
			if len(got) != 2 || string(got[0].Key) != "a/known" || !equalInt64(got[0].Size, ptr[int64](20)) ||
				string(got[1].Key) != "a/unknown" || got[1].Size != nil {
				t.Fatalf("Page a/ by %d: entries %+v", limit, got)
			}
		}

		self, got := level(t, inv, "implicit/", 1)
		if self != nil || len(got) != 1 || string(got[0].Key) != "implicit/child" || got[0].Kind != listing.KindFile || !equalInt64(got[0].Size, ptr[int64](5)) {
			t.Fatalf("Page implicit/: Self=%+v entries=%+v", self, got)
		}

		self, got = level(t, inv, "empty/", 10)
		if self == nil || string(self.Key) != "empty/" || self.Kind != listing.KindDir || len(got) != 0 {
			t.Fatalf("Page empty/: Self=%+v entries=%+v", self, got)
		}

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
	})

	t.Run("Walk", func(t *testing.T) {
		for _, req := range []listing.WalkRequest{
			{Workers: 1},
			{Workers: 4},
			{Workers: 4, ConcurrentEmit: true},
		} {
			w, sum, err := walk(t, inv, req)
			if err != nil || !sum.Complete || sum.Entries != 8 {
				t.Fatalf("Walk(%+v): sum=%+v err=%v", req, sum, err)
			}
			if got := keysOf(w.entries); !slices.Equal(got, wantAll) {
				t.Fatalf("Walk(%+v): got %q, want %q", req, got, wantAll)
			}
		}

		for _, c := range []struct {
			prefix string
			want   []string
		}{
			{"a/", []string{"a/ dir", "a/known file", "a/unknown file"}},
			{"implicit/", []string{"implicit/child file"}},
			{"empty/", []string{"empty/ dir"}},
		} {
			w, sum, err := walk(t, inv, listing.WalkRequest{Prefix: []byte(c.prefix), Workers: 1})
			if err != nil || !sum.Complete {
				t.Fatalf("Walk(%q): sum=%+v err=%v", c.prefix, sum, err)
			}
			if got := keysOf(w.entries); !slices.Equal(got, c.want) {
				t.Errorf("Walk(%q): got %q, want %q", c.prefix, got, c.want)
			}
		}
	})

	t.Run("Scan", func(t *testing.T) {
		entries, _ := scanned(t, inv, listing.ScanRequest{Limit: 1})
		if got := inOrder(entries); !slices.Equal(got, wantAll) {
			t.Fatalf("Scan(root): got %q, want %q", got, wantAll)
		}
		sub, _ := scanned(t, inv, listing.ScanRequest{Prefix: []byte("a/"), Limit: 1})
		if got := inOrder(sub); !slices.Equal(got, []string{"a/ dir", "a/known file", "a/unknown file"}) {
			t.Errorf("Scan(a/): got %q", got)
		}
	})

	t.Run("Summarize", func(t *testing.T) {
		cases := []struct {
			name        string
			target      listing.Target
			state       listing.LookupState
			selfKey     string
			selfKind    listing.Kind
			entries     int64
			bytes       *int64
			knownBytes  *int64
			sizeMissing int64
		}{
			{"root", listing.Target{Subtree: true}, listing.LookupUnknown, "", 0, 4, nil, ptr[int64](35), 1},
			{"exact a", listing.Target{Key: []byte("a")}, listing.LookupPresent, "a", listing.KindFile, 1, ptr[int64](10), ptr[int64](10), 0},
			{"subtree a/", listing.Target{Key: []byte("a/"), Subtree: true}, listing.LookupPresent, "a/", listing.KindDir, 2, nil, ptr[int64](20), 1},
			{"subtree implicit/", listing.Target{Key: []byte("implicit/"), Subtree: true}, listing.LookupAbsent, "", 0, 1, ptr[int64](5), ptr[int64](5), 0},
			{"subtree empty/", listing.Target{Key: []byte("empty/"), Subtree: true}, listing.LookupPresent, "empty/", listing.KindDir, 0, ptr[int64](0), ptr[int64](0), 0},
			{"exact link", listing.Target{Key: []byte("link")}, listing.LookupPresent, "link", listing.KindHardlink, 0, ptr[int64](0), ptr[int64](0), 0},
			{"exact a/", listing.Target{Key: []byte("a/")}, listing.LookupPresent, "a/", listing.KindDir, 0, ptr[int64](0), ptr[int64](0), 0},
		}
		targets := make([]listing.Target, len(cases))
		for i, c := range cases {
			targets[i] = c.target
		}
		sums, _, err := inv.Summarize(ctx, targets, listing.SummaryOptions{})
		if err != nil {
			t.Fatalf("Summarize: %v", err)
		}
		for i, c := range cases {
			got := sums[i]
			if got.State != c.state || !got.Complete {
				t.Errorf("%s: state=%v complete=%t, want %v true", c.name, got.State, got.Complete, c.state)
			}
			if got.Entries != c.entries || !equalInt64(got.Bytes, c.bytes) || !equalInt64(got.KnownBytes, c.knownBytes) || got.SizeMissing != c.sizeMissing {
				t.Errorf("%s: entries=%d bytes=%v known=%v sizeMissing=%d, want %d %v %v %d",
					c.name, got.Entries, got.Bytes, got.KnownBytes, got.SizeMissing, c.entries, c.bytes, c.knownBytes, c.sizeMissing)
			}
			if got.AllocatedBytes != nil || got.KnownAllocatedBytes != nil || got.AllocatedMissing != c.entries || got.FolderMarkers != 0 {
				t.Errorf("%s: alloc=%v knownAlloc=%v allocMissing=%d markers=%d, want nil nil %d 0",
					c.name, got.AllocatedBytes, got.KnownAllocatedBytes, got.AllocatedMissing, got.FolderMarkers, c.entries)
			}
			if c.selfKey != "" {
				if got.Self == nil || string(got.Self.Key) != c.selfKey || got.Self.Kind != c.selfKind {
					t.Errorf("%s: Self=%+v, want {%q, %v}", c.name, got.Self, c.selfKey, c.selfKind)
				}
			}
		}
		if s := sums[5].Self; s == nil || !equalInt64(s.Size, ptr[int64](0)) || string(s.LinkTarget) != "a/known" {
			t.Errorf("exact link Self: %+v", s)
		}

		noneSum, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{Kinds: []listing.Kind{listing.KindUnknown}})
		if err != nil || noneSum[0].Entries != 0 || noneSum[0].AllocatedBytes != nil || noneSum[0].KnownAllocatedBytes != nil {
			t.Errorf("non-counted kind: %+v, %v", noneSum, err)
		}
	})

	t.Run("Links", func(t *testing.T) {
		linkSums, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{
			Kinds: []listing.Kind{listing.KindHardlink, listing.KindSymlink},
		})
		if err != nil || linkSums[0].Entries != 2 {
			t.Fatalf("Summarize links: %+v %v, want 2 entries", linkSums, err)
		}
		hlSums, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}, {Key: []byte("link")}}, listing.SummaryOptions{
			Kinds: []listing.Kind{listing.KindHardlink},
		})
		if err != nil || hlSums[0].Entries != 1 || !equalInt64(hlSums[0].Bytes, ptr[int64](0)) ||
			hlSums[1].Entries != 1 || !equalInt64(hlSums[1].Bytes, ptr[int64](0)) {
			t.Fatalf("Summarize hardlink: %+v %v, want 1 entry with 0 bytes", hlSums, err)
		}
	})

	t.Run("Split", func(t *testing.T) {
		splitSums, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{
			Split: listing.Split{StorageClass: true, SizeBounds: []int64{10, 20}},
		})
		if err != nil || len(splitSums[0].Groups) != 4 {
			t.Fatalf("split summarize = %+v, %v; want 4 groups", splitSums, err)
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
			if g.StorageClass != nil || g.SizeBand != w.band || g.Entries != w.entries || !equalInt64(g.Bytes, w.bytes) ||
				g.SizeMissing != w.missing || g.AllocatedBytes != nil || g.KnownAllocatedBytes != nil {
				t.Errorf("split group[%d] = %+v, want %+v with nil allocated", i, g, w)
			}
		}
	})
}

// TestExternalHardlinkSizeNormalized checks that hardlink rows with a null or
// positive size column still decode and summarize with 0 logical bytes and
// preserve LinkTarget without dereferencing it.
func TestExternalHardlinkSizeNormalized(t *testing.T) {
	ctx := t.Context()
	inv := open(t, write(t, fixture{id: reader.ExternalV1, rows: []rec{
		{key: "a/known", kind: "file", size: ptr[int64](20)},
		{key: "h1", kind: "hardlink", extra: map[string]any{"link_target": "a/known"}},
		{key: "h2", kind: "hardlink", size: ptr[int64](20), extra: map[string]any{"link_target": "a/known"}},
	}}))
	for _, key := range []string{"h1", "h2"} {
		r, err := inv.Lookup(ctx, []byte(key))
		if err != nil || r.Entry == nil || r.Entry.Kind != listing.KindHardlink || !equalInt64(r.Entry.Size, ptr[int64](0)) || string(r.Entry.LinkTarget) != "a/known" {
			t.Errorf("hardlink %q lookup = %+v, %v; want Size=0 LinkTarget=a/known", key, r.Entry, err)
		}
	}
	hs, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{Kinds: []listing.Kind{listing.KindHardlink}})
	if err != nil || hs[0].Entries != 2 || !equalInt64(hs[0].Bytes, ptr[int64](0)) || hs[0].SizeMissing != 0 {
		t.Errorf("hardlink summary = %+v, %v; want 2 entries, 0 bytes, 0 missing", hs, err)
	}
}

// TestExternalOtherKind checks that ExternalV1 "other" entries are visible,
// excluded from default file summaries, and counted when KindOther is selected.
func TestExternalOtherKind(t *testing.T) {
	ctx := t.Context()
	inv := open(t, write(t, fixture{id: reader.ExternalV1, rows: []rec{
		{key: "dev0", kind: "other", size: ptr[int64](0)},
		{key: "reg", kind: "file", size: ptr[int64](7)},
	}}))
	if r, err := inv.Lookup(ctx, []byte("dev0")); err != nil || r.State != listing.LookupPresent || r.Entry.Kind != listing.KindOther {
		t.Errorf("Lookup(dev0) = %+v, %v; want KindOther", r, err)
	}
	defSum, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{})
	if err != nil || defSum[0].Entries != 1 || !equalInt64(defSum[0].Bytes, ptr[int64](7)) {
		t.Errorf("default summarize with other = %+v, %v", defSum, err)
	}
	othSum, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{Kinds: []listing.Kind{listing.KindOther}})
	if err != nil || othSum[0].Entries != 1 || !equalInt64(othSum[0].Bytes, ptr[int64](0)) {
		t.Errorf("KindOther summarize = %+v, %v", othSum, err)
	}
}

func TestTreeConformanceHDFS(t *testing.T) {
	ctx := t.Context()
	inv := open(t, write(t, fixture{id: reader.HDFSEntriesV1, rows: hdfsConformanceRows(), pageRows: 2, groupRows: 2}))
	wantAll := []string{"a file", "a/ dir", "a/known file", "empty/ dir", "symbolic symlink"}

	t.Run("Lookup", func(t *testing.T) {
		if r, err := inv.Lookup(ctx, []byte("a")); err != nil || r.State != listing.LookupPresent || r.Entry.Kind != listing.KindFile || !equalInt64(r.Entry.Size, ptr[int64](10)) {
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
	})

	t.Run("Page", func(t *testing.T) {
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
	})

	t.Run("WalkAndScan", func(t *testing.T) {
		w, ws, err := walk(t, inv, listing.WalkRequest{Workers: 2})
		if err != nil || !ws.Complete {
			t.Fatalf("HDFS Walk: %+v %v", ws, err)
		}
		if got := keysOf(w.entries); !slices.Equal(got, wantAll) {
			t.Errorf("HDFS Walk: got %q, want %q", got, wantAll)
		}

		entries, _ := scanned(t, inv, listing.ScanRequest{Limit: 1})
		if got := inOrder(entries); !slices.Equal(got, wantAll) {
			t.Errorf("HDFS Scan: got %q, want %q", got, wantAll)
		}
	})

	t.Run("Summarize", func(t *testing.T) {
		sums, _, err := inv.Summarize(ctx, []listing.Target{
			{Subtree: true},
			{Key: []byte("a")},
			{Key: []byte("a/"), Subtree: true},
			{Key: []byte("empty/"), Subtree: true},
		}, listing.SummaryOptions{})
		if err != nil {
			t.Fatalf("HDFS Summarize: %v", err)
		}
		if sums[0].Entries != 2 || !equalInt64(sums[0].Bytes, ptr[int64](30)) || sums[0].AllocatedBytes != nil || sums[0].AllocatedMissing != 2 || sums[0].Newest == nil || !sums[0].Newest.Equal(base.Add(2*time.Second)) {
			t.Errorf("HDFS root summary: %+v", sums[0])
		}
		if sums[1].Entries != 1 || !equalInt64(sums[1].Bytes, ptr[int64](10)) || sums[1].AllocatedBytes != nil {
			t.Errorf("HDFS exact a summary: %+v", sums[1])
		}
		if sums[2].Entries != 1 || !equalInt64(sums[2].Bytes, ptr[int64](20)) || sums[2].AllocatedBytes != nil {
			t.Errorf("HDFS subtree a/ summary: %+v", sums[2])
		}
		if sums[3].Entries != 0 || !equalInt64(sums[3].Bytes, ptr[int64](0)) || sums[3].AllocatedBytes != nil || sums[3].KnownAllocatedBytes != nil {
			t.Errorf("HDFS subtree empty/ summary: %+v", sums[3])
		}

		omitSums, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{OmitNewest: true})
		if err != nil || omitSums[0].Entries != 2 || !equalInt64(omitSums[0].Bytes, ptr[int64](30)) || omitSums[0].Newest != nil {
			t.Errorf("HDFS OmitNewest: %+v %v", omitSums, err)
		}
	})

	t.Run("RequiredLastModified", func(t *testing.T) {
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
	})
}

// TestTreeEvidenceAndGaps verifies unreadable-dir and partial coverage
// evidence on EntryTree schemas without treating them as local filesystems
// with mount boundaries.
func TestTreeEvidenceAndGaps(t *testing.T) {
	ctx := t.Context()

	t.Run("LocatedUnreadDir", func(t *testing.T) {
		ext := coverage(extension(reader.HDFSEntriesV1), map[string]any{
			"complete":        false,
			"unreadable":      1,
			"unread_recorded": true,
			"unread":          []map[string]any{{"key_base64": []byte("secret/"), "reason": "permission_denied"}},
		})
		inv := open(t, write(t, fixture{id: reader.HDFSEntriesV1, ext: ext, rows: hdfsConformanceRows()}))
		g, err := inv.Gaps([]byte("secret/"), true)
		if err != nil || g.Unlocated || g.UnlocatedOtherDevice || len(g.Unread) != 1 ||
			!bytes.Equal(g.Unread[0].Key, []byte("secret/")) || !errors.Is(g.Unread[0].Reason, listing.ErrAuth) {
			t.Fatalf("HDFS located gaps = %+v, %v", g, err)
		}
		if r, err := inv.Lookup(ctx, []byte("secret/file")); err != nil || r.State != listing.LookupUnknown || !errors.Is(r.Reason, listing.ErrAuth) {
			t.Errorf("HDFS Lookup(secret/file) = %+v, %v; want LookupUnknown/ErrAuth", r, err)
		}
		if r, err := inv.Lookup(ctx, []byte("a/missing")); err != nil || r.State != listing.LookupAbsent {
			t.Errorf("HDFS Lookup(a/missing) = %+v, %v; want LookupAbsent", r, err)
		}
		w, ws, err := walk(t, inv, listing.WalkRequest{Prefix: []byte("secret/"), Workers: 1})
		if err != nil || ws.Complete || len(w.unread) != 1 || !bytes.Equal(w.unread[0].Key, []byte("secret/")) || !errors.Is(w.unread[0].Reason, listing.ErrAuth) {
			t.Errorf("HDFS Walk(secret/) = unread %+v, sum %+v, err %v", w.unread, ws, err)
		}
		sums, _, err := inv.Summarize(ctx, []listing.Target{
			{Key: []byte("a/"), Subtree: true},
			{Key: []byte("secret/"), Subtree: true},
		}, listing.SummaryOptions{})
		if err != nil || !sums[0].Complete || sums[1].Complete {
			t.Errorf("HDFS Summarize completeness: a/=%t secret/=%t, err=%v", sums[0].Complete, sums[1].Complete, err)
		}
	})

	t.Run("UnlocatedPartial", func(t *testing.T) {
		ext := coverage(extension(reader.ExternalV1), map[string]any{
			"complete":   false,
			"unreadable": 2,
		})
		inv := open(t, write(t, fixture{id: reader.ExternalV1, ext: ext, rows: externalConformanceRows()}))
		gp, err := inv.Gaps(nil, true)
		if err != nil || !gp.Unlocated || gp.UnlocatedOtherDevice {
			t.Errorf("External partial gaps = %+v, %v; want Unlocated=true UnlocatedOtherDevice=false", gp, err)
		}
		if ev := inv.evidence(); !equalInt64(ev.Unlocated, ptr[int64](2)) {
			t.Errorf("External partial Unlocated = %v, want 2", ev.Unlocated)
		}
	})

	t.Run("NoMountBoundaries", func(t *testing.T) {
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
				inv := open(t, write(t, fixture{id: id, ext: coverage(extension(id), tc.set), rows: rows}))
				gt, err := inv.Gaps(nil, true)
				if err != nil || gt.UnlocatedOtherDevice {
					t.Errorf("%s %s gaps = %+v, %v; want UnlocatedOtherDevice=false", id, tc.name, gt, err)
				}
			}
		}
	})

	t.Run("ExternalWithOrigin", func(t *testing.T) {
		ext := extension(reader.ExternalV1)
		ext["origin"] = map[string]any{"kind": "listing", "format": "tsv"}
		inv := open(t, write(t, fixture{id: reader.ExternalV1, ext: ext, rows: externalConformanceRows()}))
		if r, err := inv.Lookup(ctx, []byte("missing")); err != nil || r.State != listing.LookupUnknown {
			t.Errorf("External with origin Lookup(missing) = %+v, %v; want LookupUnknown", r, err)
		}
		if r, err := inv.Lookup(ctx, []byte("a")); err != nil || r.State != listing.LookupPresent || !equalInt64(r.Entry.Size, ptr[int64](10)) {
			t.Errorf("External with origin Lookup(a) = %+v, %v; want present", r, err)
		}
		sums, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{})
		if err != nil || sums[0].Complete || sums[0].Entries != 4 || !equalInt64(sums[0].KnownBytes, ptr[int64](35)) || sums[0].SizeMissing != 1 {
			t.Errorf("External with origin Summarize = %+v, %v", sums, err)
		}
	})
}

// TestTreeNonDirectoryPrefixScope covers an ExternalV1 dataset with a
// non-directory scope prefix (such as swath import listing --prefix report).
func TestTreeNonDirectoryPrefixScope(t *testing.T) {
	ctx := t.Context()
	ext := extension(reader.ExternalV1)
	ext["scope"] = map[string]any{"kind": "prefix", "prefix": "report"}
	rows := []rec{
		{key: "report.csv", kind: "file", size: ptr[int64](10)},
		{key: "reports/data", kind: "file", size: ptr[int64](20)},
	}
	inv := open(t, write(t, fixture{id: reader.ExternalV1, ext: ext, rows: rows, pageRows: 1}))

	if _, err := inv.Page(ctx, listing.PageRequest{Prefix: nil, Limit: 10}); !errors.Is(err, listing.ErrOutOfScope) {
		t.Errorf("Page(root) = %v, want ErrOutOfScope", err)
	}
	if _, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte("reports"), Limit: 10}); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Errorf("Page(reports) = %v, want ErrInvalidRequest", err)
	}
	if _, err := inv.Walk(ctx, listing.WalkRequest{Prefix: []byte("reports")}, func(listing.WalkBatch) error { return nil }); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Errorf("Walk(reports) = %v, want ErrInvalidRequest", err)
	}

	wantRoot := []child{{"report.csv", listing.KindFile}, {"reports/", listing.KindDir}}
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
	if self, got := level(t, inv, "reports/", 10); self != nil || len(got) != 1 || string(got[0].Key) != "reports/data" {
		t.Fatalf("Page(reports/): self=%+v got=%+v", self, got)
	}

	wantEntries := []string{"report.csv file", "reports/data file"}
	entries, _ := scanned(t, inv, listing.ScanRequest{Prefix: []byte("report"), Limit: 1})
	if got := inOrder(entries); !slices.Equal(got, wantEntries) {
		t.Fatalf("Scan(report) = %q, want %q", got, wantEntries)
	}

	w, ws, err := walk(t, inv, listing.WalkRequest{Prefix: []byte("report"), Workers: 2})
	if err != nil || !ws.Complete || !slices.Equal(keysOf(w.entries), wantEntries) {
		t.Fatalf("Walk(report): entries=%+v sum=%+v err=%v", w.entries, ws, err)
	}

	sums, _, err := inv.Summarize(ctx, []listing.Target{
		{Key: []byte("report"), Subtree: true},
		{Key: []byte("reports/"), Subtree: true},
		{Key: []byte("report.csv")},
		{Key: []byte("other")},
	}, listing.SummaryOptions{})
	if err != nil {
		t.Fatalf("Summarize: %v", err)
	}
	if sums[0].Entries != 2 || !equalInt64(sums[0].Bytes, ptr[int64](30)) || sums[0].AllocatedBytes != nil || !sums[0].Complete {
		t.Errorf("Summarize(report subtree) = %+v", sums[0])
	}
	if sums[1].Entries != 1 || !equalInt64(sums[1].Bytes, ptr[int64](20)) || sums[1].AllocatedBytes != nil || !sums[1].Complete {
		t.Errorf("Summarize(reports/ subtree) = %+v", sums[1])
	}
	if sums[2].Entries != 1 || !equalInt64(sums[2].Bytes, ptr[int64](10)) || sums[2].AllocatedBytes != nil || !sums[2].Complete {
		t.Errorf("Summarize(report.csv) = %+v", sums[2])
	}
	if sums[3].State != listing.LookupUnknown || !errors.Is(sums[3].Reason, listing.ErrOutOfScope) || sums[3].Entries != 0 || sums[3].AllocatedBytes != nil || sums[3].KnownAllocatedBytes != nil {
		t.Errorf("Summarize(other out-of-scope) = %+v", sums[3])
	}

	if g, err := inv.Gaps([]byte("report"), true); err != nil || g.Unlocated || g.UnlocatedOtherDevice || len(g.Unread) != 0 {
		t.Errorf("Gaps(report) = %+v, %v", g, err)
	}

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
