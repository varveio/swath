// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"os"
	"reflect"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/seekparquet/go/experimental/overlay"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

func TestOverlayMatchesFreshInventory(t *testing.T) {
	ctx := context.Background()
	entry := func(key, kind string, ino uint64) rec {
		return rec{key: key, kind: kind, size: ptr(int64(ino)), modified: ptr(base.Add(time.Duration(ino) * time.Second)),
			links: ptr[uint32](1), inode: &ino, dev: ptr[uint64](1), alloc: ptr[int64](512)}
	}
	before := []rec{
		entry("a!", "file", 1), entry("a/", "dir", 2), entry("a/nested/", "dir", 3), entry("a/nested/old", "file", 4),
		entry("a/old", "file", 5), entry("a0/", "dir", 6), entry("a0/retained", "file", 7), entry("link", "symlink", 8),
		entry("unknown", "unknown", 9), entry("z", "file", 10),
	}
	folderRows := []rec{entry("a/", "dir", 11), entry("a/empty/", "dir", 12), entry("a/nested/", "dir", 13), entry("a/nested/middle", "file", 14), entry("a/new", "file", 15)}
	nestedRows := []rec{entry("a/nested/", "dir", 16), entry("a/nested/final", "file", 17)}
	after := []rec{before[0], folderRows[0], folderRows[1], nestedRows[0], nestedRows[1], folderRows[4], before[5], before[6], before[7], before[8], before[9]}
	baseInventory := open(t, write(t, fixture{id: reader.LocalV1, rows: before}))
	folderInventory := open(t, write(t, fixture{id: reader.LocalV1, rows: folderRows}))
	nestedInventory := open(t, write(t, fixture{id: reader.LocalV1, rows: nestedRows}))
	oracle := open(t, write(t, fixture{id: reader.LocalV1, rows: after}))

	store := overlayMemory{}
	oldFinish := *baseInventory.base.Finished
	folderFinish := oldFinish.Add(time.Hour)
	nestedFinish := folderFinish.Add(time.Hour)
	initial := overlayReplace(t, overlay.View{Store: store}, overlay.Range{}, "base", oldFinish)
	v := overlayReplace(t, initial, overlay.Range{Start: []byte("a/"), End: []byte("a0")}, "folder", folderFinish)
	v = overlayReplace(t, v, overlay.Range{Start: []byte("a/nested/"), End: []byte("a/nested0")}, "nested", nestedFinish)
	opened := map[string]*Inventory{"base": baseInventory, "folder": folderInventory, "nested": nestedInventory}
	resolve := func(_ context.Context, id string) (*Inventory, func(), error) {
		if inv := opened[id]; inv != nil {
			return inv, nil, nil
		}
		return nil, nil, os.ErrNotExist
	}
	got, err := OpenOverlay(v, baseInventory, resolve)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("lookup", func(t *testing.T) {
		for _, key := range []string{"a", "a/", "a!", "a/old", "a/empty/", "a/nested/middle", "a/nested/final", "a0/retained", "link/child", "unknown/child"} {
			a, aErr := got.Lookup(ctx, []byte(key))
			b, bErr := oracle.Lookup(ctx, []byte(key))
			if key == "a" && (a.Evidence.Finished == nil || !a.Evidence.Finished.Equal(folderFinish)) {
				t.Errorf("Lookup(%q) finish = %v, want the directory row's finish %v", key, a.Evidence.Finished, folderFinish)
			}
			a.Evidence, b.Evidence = listing.Evidence{}, listing.Evidence{}
			if !errors.Is(aErr, bErr) || !reflect.DeepEqual(a, b) {
				t.Errorf("Lookup(%q) = (%+v, %v), want (%+v, %v)", key, a, aErr, b, bErr)
			}
		}
	})
	t.Run("walk", func(t *testing.T) {
		for _, prefix := range []string{"", "a/", "a/empty/", "a/nested/", "a0/", "a/missing/", "a!/", "link/child/", "unknown/"} {
			req := listing.WalkRequest{Prefix: []byte(prefix), Workers: 1}
			var actual, expected []listing.Entry
			a, aErr := got.Walk(ctx, req, appendWalk(&actual))
			b, bErr := oracle.Walk(ctx, req, appendWalk(&expected))
			if !errors.Is(aErr, bErr) || !reflect.DeepEqual(actual, expected) || a.Complete != b.Complete || a.Entries != b.Entries {
				t.Errorf("Walk(%q) = %d rows, complete=%v, %v. Want %d rows, complete=%v, %v", prefix, len(actual), a.Complete, aErr, len(expected), b.Complete, bErr)
			}
			if prefix == "a/" && (a.Evidence.Finished == nil || !a.Evidence.Finished.Equal(folderFinish)) {
				t.Errorf("Walk(%q) finish = %v, want %v", prefix, a.Evidence.Finished, folderFinish)
			}
		}
	})
	t.Run("pages", func(t *testing.T) {
		for _, prefix := range []string{"", "a/", "a/empty/", "a/nested/", "a0/", "a/missing/", "a!/", "link/child/", "unknown/"} {
			aReq := listing.PageRequest{Prefix: []byte(prefix), Limit: 1}
			bReq := aReq
			for i := 0; ; i++ {
				a, aErr := got.Page(ctx, aReq)
				b, bErr := oracle.Page(ctx, bReq)
				rows, rowsErr := got.PageEntries(ctx, aReq)
				rowsExpected := a
				rowsExpected.Evidence = listing.Evidence{}
				if !errors.Is(rowsErr, aErr) || !reflect.DeepEqual(rows, rowsExpected) {
					t.Fatalf("PageEntries(%q) page %d = (%+v, %v), want (%+v, %v)", prefix, i, rows, rowsErr, rowsExpected, aErr)
				}
				if !errors.Is(aErr, bErr) || !reflect.DeepEqual(a.Self, b.Self) || !reflect.DeepEqual(a.Entries, b.Entries) || (a.Next == "") != (b.Next == "") {
					t.Errorf("Page(%q) page %d = (%+v, %v), want (%+v, %v)", prefix, i, a, aErr, b, bErr)
					break
				}
				if a.Next == "" {
					break
				}
				aReq.Token, bReq.Token = a.Next, b.Next
			}
		}
	})
	t.Run("summaries", func(t *testing.T) {
		targets := []listing.Target{{Subtree: true}, {Key: []byte("a/"), Subtree: true}, {Key: []byte("a")},
			{Key: []byte("a/empty/"), Subtree: true}, {Key: []byte("a/nested/"), Subtree: true},
			{Key: []byte("a/old")}, {Key: []byte("a0/"), Subtree: true}, {Key: []byte("link/child")}}
		opts := listing.SummaryOptions{Kinds: []listing.Kind{listing.KindFile, listing.KindDir}, Split: listing.Split{SizeBounds: []int64{5, 12}}}
		a, _, aErr := got.Summarize(ctx, targets, opts)
		b, _, bErr := oracle.Summarize(ctx, targets, opts)
		if aErr != nil || bErr != nil {
			t.Fatalf("Summarize errors: overlay %v, fresh %v", aErr, bErr)
		}
		for i, first := range a {
			if !reflect.DeepEqual(first, b[i]) {
				t.Errorf("Summarize(%q) = %+v, want %+v", targets[i].Key, first, b[i])
			}
		}
	})
	t.Run("empty range evidence", func(t *testing.T) {
		deleted := overlayReplace(t, v, overlay.Range{Start: []byte("a/empty/"), End: []byte("a/empty0")}, "", oldFinish)
		withDeletion, err := OpenOverlay(deleted, baseInventory, resolve)
		if err != nil {
			t.Fatal(err)
		}
		var rows []listing.Entry
		walked, err := withDeletion.Walk(ctx, listing.WalkRequest{Prefix: []byte("a/")}, appendWalk(&rows))
		if err != nil || !walked.Complete || walked.Entries != 4 || walked.Evidence.Finished == nil || !walked.Evidence.Finished.Equal(oldFinish) {
			t.Fatalf("Walk across empty range = %+v, %v, want 4 complete rows with finish %v", walked, err, oldFinish)
		}
		missing, err := withDeletion.Lookup(ctx, []byte("a/empty/"))
		if err != nil || missing.State != listing.LookupAbsent || missing.Evidence.Finished == nil || !missing.Evidence.Finished.Equal(oldFinish) {
			t.Fatalf("Lookup in empty range = %+v, %v, want absence with finish %v", missing, err, oldFinish)
		}
	})
	t.Run("old root and cursor", func(t *testing.T) {
		prior, err := OpenOverlay(initial, baseInventory, resolve)
		if err != nil {
			t.Fatal(err)
		}
		old, err := prior.Lookup(ctx, []byte("a/old"))
		if err != nil || old.State != listing.LookupPresent {
			t.Fatalf("old version lost an old row: %+v, %v", old, err)
		}
		p, err := prior.Page(ctx, listing.PageRequest{Limit: 1})
		if err != nil || p.Next == "" {
			t.Fatalf("old first page has no cursor: %+v, %v", p, err)
		}
		if _, err := got.Page(ctx, listing.PageRequest{Token: p.Next, Limit: 1}); !errors.Is(err, listing.ErrInvalidToken) {
			t.Fatalf("new version accepts an old token: %v", err)
		}
	})
}

func appendWalk(out *[]listing.Entry) func(listing.WalkBatch) error {
	return func(batch listing.WalkBatch) error {
		for i := range batch.Entries {
			*out = append(*out, *cloneEntry(&batch.Entries[i]))
		}
		return nil
	}
}

func TestOverlayEvidenceSkipsNoGaps(t *testing.T) {
	baseInv := open(t, write(t, fixture{id: reader.LocalV1, rows: []rec{{key: "a/", kind: "dir"}}}))
	end := *baseInv.base.Finished
	v := overlayReplace(t, overlay.View{Store: overlayMemory{}}, overlay.Range{Start: []byte("a/"), End: []byte("a0")}, "patch", end)
	v = overlayReplace(t, v, overlay.Range{Start: []byte("c/"), End: []byte("c0")}, "", end)
	o, err := OpenOverlay(v, baseInv, func(context.Context, string) (*Inventory, func(), error) { return baseInv, nil, nil })
	if err != nil {
		t.Fatal(err)
	}

	for _, span := range []seekparquet.Span{{}, {Start: []byte("a/"), End: []byte("c0")}, {End: []byte("a0")}, {Start: []byte("c/")}} {
		e, err := o.Evidence(t.Context(), span)
		if err != nil || e.Unlocated != nil || e.Finished != nil {
			t.Fatalf("gap in %+v reported %+v, error %v", span, e, err)
		}
	}
	e, err := o.Evidence(t.Context(), seekparquet.PrefixSpan([]byte("c/")))
	if err != nil || e.Unlocated == nil || *e.Unlocated != 0 || e.Finished == nil {
		t.Fatalf("dated empty range evidence %+v, error %v", e, err)
	}
	missing, err := o.Lookup(t.Context(), []byte("b/x"))
	if err != nil || missing.State != listing.LookupUnknown {
		t.Fatalf("uncovered b/x lookup %+v, error %v", missing, err)
	}
}

type overlayMemory map[string][]byte

func (m overlayMemory) Get(_ context.Context, id string) ([]byte, error) {
	b, ok := m[id]
	if !ok {
		return nil, os.ErrNotExist
	}
	return bytes.Clone(b), nil
}

func (m overlayMemory) Put(_ context.Context, id string, data []byte) error {
	m[id] = bytes.Clone(data)
	return nil
}

func overlayReplace(t *testing.T, v overlay.View, r overlay.Range, source string, finished time.Time) overlay.View {
	t.Helper()
	e, err := json.Marshal(listing.Evidence{Started: new(finished.Add(-time.Second)), Finished: &finished, Unlocated: new(int64)})
	if err != nil {
		t.Fatal(err)
	}
	v, err = v.Replace(context.Background(), []overlay.Range{r}, overlay.Binding{Source: source, Evidence: e})
	if err != nil {
		t.Fatal(err)
	}
	return v
}
