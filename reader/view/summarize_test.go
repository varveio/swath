// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/parquet-go/parquet-go"
	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// TestSummarizeMatchesTheRecords summarizes every prefix as a subtree and
// every key as an exact target, overlapping, in one call per kind
// selection, with and without counting folder markers, and checks each
// against the records alone: what is at the key, and the counted entries'
// totals, whose folder markers are those a walk hands on. Its datasets
// end a row group every 32 rows.
func TestSummarizeMatchesTheRecords(t *testing.T) {
	all := []listing.Kind(nil)
	for _, c := range []struct {
		id    reader.SchemaID
		rows  []rec
		kinds [][]listing.Kind
	}{
		{reader.S3ObjectsV1, objects(), [][]listing.Kind{all, {listing.KindObject}, {listing.KindFile}}},
		{reader.GCSObjectsV1, objects(), [][]listing.Kind{all}},
		{reader.VercelObjectsV1, vercelObjects(), [][]listing.Kind{all}},
		{reader.AzureObjectsV1, objects(), [][]listing.Kind{all}},
		{reader.LocalV1, tree(), [][]listing.Kind{all, {listing.KindFile}, {listing.KindDir, listing.KindSymlink}, {listing.KindOther}, {listing.KindUnknown}, {listing.KindPrefix}}},
		{reader.LocalV1, namesOnly(tree()), [][]listing.Kind{all, {listing.KindFile}}},
		{reader.S3ObjectsV1, markerObjects(), [][]listing.Kind{all, {listing.KindFile}}},
		{reader.LocalV1, markerTree(), [][]listing.Kind{all, {listing.KindDir}}},
	} {
		isLocal := c.id == reader.LocalV1
		inv := open(t, write(t, fixture{id: c.id, rows: c.rows, groupRows: 32}))
		markers := folderMarkers(t, inv, c.rows)
		byKey := map[string]rec{}
		var targets []listing.Target
		for _, p := range scopes(c.rows, isLocal) {
			targets = append(targets, listing.Target{Key: []byte(p), Subtree: true})
		}
		for _, r := range c.rows {
			byKey[r.key] = r
			targets = append(targets, listing.Target{Key: []byte(r.key)})
		}
		targets = append(targets, listing.Target{Key: []byte("missing")}, listing.Target{Key: []byte("d")}, listing.Target{Key: []byte("missing/"), Subtree: true})

		for _, opts := range kindsAndMarkers(c.kinds) {
			kinds := opts.Kinds
			sums, e, err := inv.Summarize(context.Background(), targets, opts)
			if err != nil || len(sums) != len(targets) {
				t.Fatalf("%s %+v: %d summaries, %+v, %v", c.id, opts, len(sums), e, err)
			}
			for i, target := range targets {
				s, key := sums[i], string(target.Key)
				name := key
				if isLocal && !strings.HasSuffix(key, "/") {
					if _, ok := byKey[key+"/"]; ok {
						name = key + "/"
					}
				}
				r, present := byKey[name]
				switch {
				case key == "":
					if s.State != listing.LookupUnknown || !errors.Is(s.Reason, errRoot) || s.Self != nil {
						t.Fatalf("%s: root %v %v", c.id, s.State, s.Reason)
					}
				case present:
					if s.State != listing.LookupPresent || s.Self == nil || !sameEntry(*s.Self, r, isLocal) {
						t.Fatalf("%s: %q = %v %+v, want %+v", c.id, key, s.State, s.Self, r)
					}
				default:
					if s.State != listing.LookupAbsent || s.Self != nil {
						t.Fatalf("%s: %q = %v %+v, want absent", c.id, key, s.State, s.Self)
					}
				}
				keep := func(r rec) bool { return r.key == name }
				if target.Subtree {
					keep = func(r rec) bool { return strings.HasPrefix(r.key, key) }
				}
				want := totalsOf(c.rows, isLocal, kinds, keep)
				if opts.CountFolderMarkers {
					want.FolderMarkers = totalsOf(markers, isLocal, kinds, keep).Entries
				}
				if !sameTotals(s.Totals, want) || !s.Complete {
					t.Fatalf("%s %+v: %q subtree %t = %s, complete %t; want %s", c.id, opts, key, target.Subtree, showTotals(s.Totals), s.Complete, showTotals(want))
				}
			}
		}
	}
}

// kindsAndMarkers are the options of each kind selection, without and
// with counting folder markers.
func kindsAndMarkers(kinds [][]listing.Kind) []listing.SummaryOptions {
	var out []listing.SummaryOptions
	for _, k := range kinds {
		out = append(out, listing.SummaryOptions{Kinds: k}, listing.SummaryOptions{Kinds: k, CountFolderMarkers: true})
	}
	return out
}

// A summary that omits Newest is the one that does not, with every Newest
// nil, for object and local inventories, with and without a split.
func TestSummarizeOmitNewest(t *testing.T) {
	for _, c := range []struct {
		id   reader.SchemaID
		rows []rec
	}{{reader.S3ObjectsV1, objects()}, {reader.LocalV1, tree()}} {
		isLocal := c.id == reader.LocalV1
		inv := open(t, write(t, fixture{id: c.id, rows: c.rows}))
		var targets []listing.Target
		for _, p := range scopes(c.rows, isLocal) {
			targets = append(targets, listing.Target{Key: []byte(p), Subtree: true})
		}
		for _, r := range c.rows {
			targets = append(targets, listing.Target{Key: []byte(r.key)})
		}
		for _, split := range []listing.Split{{}, {StorageClass: true, SizeBounds: []int64{2, 100}}} {
			want, wantEvidence, err := inv.Summarize(t.Context(), targets, listing.SummaryOptions{Split: split})
			if err != nil {
				t.Fatal(err)
			}
			dated := false
			for i := range want {
				dated = dated || want[i].Newest != nil
				want[i].Newest = nil
				for j := range want[i].Groups {
					want[i].Groups[j].Newest = nil
				}
			}
			if !dated {
				t.Fatalf("%s: no target has a Newest to omit", c.id)
			}
			got, evidence, err := inv.Summarize(t.Context(), targets, listing.SummaryOptions{Split: split, OmitNewest: true})
			if err != nil || !reflect.DeepEqual(got, want) || !reflect.DeepEqual(evidence, wantEvidence) {
				t.Fatalf("%s %+v: omitting Newest gave %+v, %v; want %+v", c.id, split, got, err, want)
			}
		}
	}
}

// TestSummarizeFolderMarkers: counting folder markers changes nothing but
// FolderMarkers, in Totals and in Groups. They count the empty objects
// whose keys end in "/", a subtree's own key among them, at any depth and
// in every part and row group; not an empty object whose key does not end
// in "/", nor one whose key does that is not empty or has no size; and
// none in a local inventory, whose keys that end in "/" are directories,
// an empty one included.
func TestSummarizeFolderMarkers(t *testing.T) {
	sub := func(key string) listing.Target { return listing.Target{Key: []byte(key), Subtree: true} }
	exact := func(key string) listing.Target { return listing.Target{Key: []byte(key)} }
	for _, c := range []struct {
		id      reader.SchemaID
		rows    []rec
		kinds   []listing.Kind
		targets []listing.Target
		markers []int64
	}{
		{reader.S3ObjectsV1, markerObjects(), nil,
			[]listing.Target{sub(""), sub("a/"), exact("a/"), sub("a/c/"), sub("bulk/"), sub("wide/"), exact("nulls/"), exact("a/_SUCCESS"), exact("a/full/"), exact("a/nosize/")},
			[]int64{32, 3, 1, 2, 15, 11, 1, 0, 0, 0}},
		{reader.LocalV1, markerTree(), []listing.Kind{listing.KindFile, listing.KindDir},
			[]listing.Target{sub(""), sub("empty/"), exact("empty/"), sub("d/")},
			[]int64{0, 0, 0, 0}},
	} {
		dir := write(t, fixture{id: c.id, rows: c.rows, groupRows: 32})
		if parts, groups := shape(t, dir); c.id != reader.LocalV1 && (parts < 2 || groups <= parts) {
			t.Fatalf("%s: %d parts, %d row groups: the fixture needs several of each", c.id, parts, groups)
		}
		inv := open(t, dir)
		for _, split := range []listing.Split{{}, {StorageClass: true, SizeBounds: []int64{1, 10}}} {
			opts := listing.SummaryOptions{Kinds: c.kinds, Split: split}
			off, offEvidence, err := inv.Summarize(t.Context(), c.targets, opts)
			if err != nil {
				t.Fatal(err)
			}
			opts.CountFolderMarkers = true
			on, onEvidence, err := inv.Summarize(t.Context(), c.targets, opts)
			if err != nil {
				t.Fatal(err)
			}
			for i := range on {
				if on[i].FolderMarkers != c.markers[i] || on[i].Entries == 0 {
					t.Errorf("%s %+v: %q subtree %t: %s, want %d folder markers", c.id, split, c.targets[i].Key, c.targets[i].Subtree, showTotals(on[i].Totals), c.markers[i])
				}
				on[i].FolderMarkers = 0
				for j := range on[i].Groups {
					on[i].Groups[j].FolderMarkers = 0
				}
			}
			if !reflect.DeepEqual(on, off) || !reflect.DeepEqual(onEvidence, offEvidence) {
				t.Errorf("%s %+v: counting folder markers changed more than their counts:\n%+v\n%+v", c.id, split, on, off)
			}
		}
	}
}

// shape is the number of parts of the dataset at dir and of their row
// groups.
func shape(t *testing.T, dir string) (parts, groups int) {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "data", "*.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	for _, name := range files {
		f, err := os.Open(name)
		if err != nil {
			t.Fatal(err)
		}
		info, err := f.Stat()
		if err != nil {
			t.Fatal(err)
		}
		pf, err := parquet.OpenFile(f, info.Size())
		if err != nil {
			t.Fatal(err)
		}
		groups += len(pf.RowGroups())
		_ = f.Close()
	}
	return len(files), groups
}

func TestSummarizeTargetEvidenceUnrefreshed(t *testing.T) {
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: objects()}))
	targets := []listing.Target{
		{Subtree: true},
		{Key: []byte("a/"), Subtree: true},
		{Key: []byte("missing")},
	}
	out, ev, err := inv.Summarize(context.Background(), targets, listing.SummaryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if want := inv.evidence(); !reflect.DeepEqual(ev, want) {
		t.Fatalf("aggregate evidence %+v, want listing evidence %+v", ev, want)
	}
	for i, got := range out {
		if !reflect.DeepEqual(got.Evidence, ev) {
			t.Errorf("target %q: evidence %+v, want aggregate evidence %+v", targets[i].Key, got.Evidence, ev)
		}
	}
}

// TestSummarizeUnknownKind: an entry of unknown kind is counted only when
// KindUnknown is selected, never as a file or another kind, and nothing
// at or under it is absent.
func TestSummarizeUnknownKind(t *testing.T) {
	inv := open(t, write(t, fixture{id: reader.LocalV1, rows: tree()}))
	targets := []listing.Target{
		{Subtree: true}, {Key: []byte("u")}, {Key: []byte("u/"), Subtree: true}, {Key: []byte("u/x")}, {Key: []byte("fifo/x")},
	}
	for _, c := range []struct {
		kinds       []listing.Kind
		root, entry int64
	}{
		{nil, 5, 0},
		{[]listing.Kind{listing.KindFile}, 5, 0},
		{[]listing.Kind{listing.KindOther}, 1, 0},
		{[]listing.Kind{listing.KindUnknown}, 1, 1},
	} {
		sums, _, err := inv.Summarize(context.Background(), targets, listing.SummaryOptions{Kinds: c.kinds})
		if err != nil {
			t.Fatal(err)
		}
		if sums[0].Entries != c.root || sums[1].Entries != c.entry || sums[1].State != listing.LookupPresent || sums[1].Self.Kind != listing.KindUnknown {
			t.Errorf("%v: the root counts %d, u %d (%v %+v); want %d and %d", c.kinds, sums[0].Entries, sums[1].Entries, sums[1].State, sums[1].Self, c.root, c.entry)
		}
		for _, s := range sums[2:4] {
			if s.State != listing.LookupUnknown || !errors.Is(s.Reason, errUnresolvedKind) || s.Entries != 0 {
				t.Errorf("%v: under u: %v %v %d", c.kinds, s.State, s.Reason, s.Entries)
			}
		}
		if s := sums[4]; s.State != listing.LookupAbsent || s.Reason != nil {
			t.Errorf("%v: under a FIFO: %v %v", c.kinds, s.State, s.Reason)
		}
	}
}

// TestSummarizeNullsAndOverflow: a counted entry without a size or a time,
// and a sum that overflows, make that total nil, never a partial sum.
func TestSummarizeNullsAndOverflow(t *testing.T) {
	rs := []rec{
		{key: "big/1", size: ptr[int64](math.MaxInt64), modified: ptr(base)},
		{key: "big/2", size: ptr[int64](1), modified: ptr(base.Add(time.Hour))},
		{key: "n/1", size: ptr[int64](4), modified: ptr(base)},
		{key: "n/2", modified: ptr(base)},
		{key: "t/1", size: ptr[int64](4)},
	}
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: rs}))
	targets := []listing.Target{{Key: []byte("big/"), Subtree: true}, {Key: []byte("n/"), Subtree: true}, {Key: []byte("t/"), Subtree: true}, {Key: []byte("n/2")}}
	sums, _, err := inv.Summarize(context.Background(), targets, listing.SummaryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if s := sums[0]; s.Entries != 2 || s.Bytes != nil || s.Newest == nil || !s.Newest.Equal(base.Add(time.Hour)) || s.AllocatedBytes != nil {
		t.Errorf("overflow: %s", showTotals(s.Totals))
	}
	if s := sums[1]; s.Entries != 2 || s.Bytes != nil || s.Newest == nil {
		t.Errorf("a missing size: %s", showTotals(s.Totals))
	}
	if s := sums[2]; s.Entries != 1 || s.Bytes == nil || *s.Bytes != 4 || s.Newest != nil {
		t.Errorf("a missing time: %s", showTotals(s.Totals))
	}
	if s := sums[3]; s.Entries != 1 || s.Bytes != nil || s.Newest == nil {
		t.Errorf("an exact target without a size: %s", showTotals(s.Totals))
	}
}

// TestSummarizeScopeAndCoverage: a target outside the scope is unknown
// and counts nothing; a key absent from a listing that may lack entries
// is unknown, while what it holds is still counted, and no target of such
// a listing is complete.
func TestSummarizeScopeAndCoverage(t *testing.T) {
	ctx := context.Background()
	ext := extension(reader.S3ObjectsV1)
	ext["scope"] = map[string]any{"kind": "prefix", "prefix": "a/"}
	rs := objects()[1:5]
	prefixed := open(t, write(t, fixture{id: reader.S3ObjectsV1, ext: ext, rows: rs}))
	sums, e, err := prefixed.Summarize(ctx, []listing.Target{{Subtree: true}, {Key: []byte("a"), Subtree: true}, {Key: []byte("z")}, {Key: []byte("a/"), Subtree: true}}, listing.SummaryOptions{})
	if err != nil || string(e.Scope) != "a/" {
		t.Fatalf("%+v, %v", e, err)
	}
	for i := range 3 {
		if s := sums[i]; s.State != listing.LookupUnknown || !errors.Is(s.Reason, listing.ErrOutOfScope) || s.Entries != 0 || s.Complete {
			t.Errorf("target %d outside the scope: %+v", i, s)
		}
	}
	if s := sums[3]; s.State != listing.LookupPresent || s.Entries != 4 || *s.Bytes != 115 || !s.Complete {
		t.Errorf("the scope: %+v %s", s, showTotals(s.Totals))
	}

	partial := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: objects(), ext: coverage(extension(reader.S3ObjectsV1), map[string]any{"complete": false, "unreadable": 5})}))
	sums, e, err = partial.Summarize(ctx, []listing.Target{{Key: []byte("missing")}, {Key: []byte("a/"), Subtree: true}}, listing.SummaryOptions{})
	if err != nil || *e.Unlocated != 5 || sums[0].State != listing.LookupUnknown || sums[0].Reason != nil || sums[0].Complete || sums[1].Complete || sums[1].Entries != 4 {
		t.Fatalf("partial: %+v, %+v, %v", sums, e, err)
	}
}

// TestSummarizeCancelled: a cancelled ctx ends the call with its error.
func TestSummarizeCancelled(t *testing.T) {
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: objects()}))
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if _, _, err := inv.Summarize(ctx, []listing.Target{{Subtree: true}}, listing.SummaryOptions{}); !errors.Is(err, context.Canceled) {
		t.Fatalf("Summarize = %v", err)
	}
	if sums, e, err := inv.Summarize(context.Background(), nil, listing.SummaryOptions{}); err != nil || len(sums) != 0 {
		t.Fatalf("no targets: %v, %+v, %v", sums, e, err)
	}
}

// summarizeCold summarizes targets twice over the dataset in dir, no part of
// it checked before: it returns the answers and the bytes each read.
func summarizeCold(t *testing.T, dir string, targets []listing.Target, opts listing.SummaryOptions) (answers [2]answer, bytes [2]int64) {
	t.Helper()
	inv, src := cold(t, dir)
	for i := range answers {
		clear(src.read)
		a := &answers[i]
		if a.sums, a.evidence, a.err = inv.Summarize(t.Context(), targets, opts); a.err != nil {
			t.Fatal(a.err)
		}
		for _, n := range src.read {
			bytes[i] += n
		}
	}
	return answers, bytes
}

// TestSummarizeTrustKeyOrder: a summary that does not check the keys is the
// one that does, over parts no read had opened, for object and local
// inventories, overlapping, repeated, exact and absent targets, any split and
// kinds, with and without counting folder markers.
func TestSummarizeTrustKeyOrder(t *testing.T) {
	sub := func(key string) listing.Target { return listing.Target{Key: []byte(key), Subtree: true} }
	exact := func(key string) listing.Target { return listing.Target{Key: []byte(key)} }
	for _, c := range []struct {
		id      reader.SchemaID
		rows    []rec
		kinds   []listing.Kind
		targets []listing.Target
	}{
		{reader.S3ObjectsV1, markerObjects(), nil,
			[]listing.Target{sub("wide/"), sub(""), sub("a/"), sub("a/"), exact("a/"), sub("a/c/"), sub("bulk/"), sub("absent/")}},
		{reader.LocalV1, markerTree(), []listing.Kind{listing.KindFile, listing.KindDir},
			[]listing.Target{sub("d/"), sub(""), sub("empty/"), exact("empty/")}},
	} {
		dir := write(t, fixture{id: c.id, rows: c.rows, groupRows: 32})
		for _, split := range []listing.Split{{}, {StorageClass: true, SizeBounds: []int64{1, 10}}} {
			for _, markers := range []bool{false, true} {
				opts := listing.SummaryOptions{Kinds: c.kinds, Split: split, CountFolderMarkers: markers, Workers: 3}
				want, _ := summarizeCold(t, dir, c.targets, opts)
				opts.TrustKeyOrder = true
				got, _ := summarizeCold(t, dir, c.targets, opts)
				if !reflect.DeepEqual(got, want) {
					t.Errorf("%s %+v:\n%s, want\n%s", c.id, opts, dump(t, got[0].sums), dump(t, want[0].sums))
				}
				root := want[0].sums[1].Totals
				if root.Entries == 0 {
					t.Fatalf("%s: the root has no entry", c.id)
				}
				if c.id == reader.S3ObjectsV1 && markers != (root.FolderMarkers > 0) {
					t.Fatalf("%s %+v: the root has %d folder markers", c.id, opts, root.FolderMarkers)
				}
			}
		}
	}
}

// TestSummarizeTrustKeyOrderReads: without the key check a summary reads
// the keys that find its targets and no more. The one with it reads
// them all, once: a second reads none again, and then costs what the other
// does.
func TestSummarizeTrustKeyOrderReads(t *testing.T) {
	rows := make([]rec, 20000)
	for i := range rows {
		// Digits that compress badly, so that the keys are most of the bytes.
		rows[i] = rec{key: fmt.Sprintf("k/%06d/%016x", i, uint64(i+1)*0x9e3779b97f4a7c15), size: ptr(int64(i % 7)), modified: ptr(base)}
	}
	dir := write(t, fixture{id: reader.S3ObjectsV1, rows: rows, pageRows: 1000, groupRows: 5000, partBytes: 64 << 10})
	if parts, _ := shape(t, dir); parts < 3 {
		t.Fatalf("%d parts: the fixture needs one that holds neither end of the target", parts)
	}
	targets := []listing.Target{{Subtree: true}}
	checked, checkedBytes := summarizeCold(t, dir, targets, listing.SummaryOptions{})
	skipped, skippedBytes := summarizeCold(t, dir, targets, listing.SummaryOptions{TrustKeyOrder: true})
	if !reflect.DeepEqual(skipped, checked) || skipped[0].sums[0].Entries != int64(len(rows)) {
		t.Fatalf("summaries %s, want %s", dump(t, skipped[0].sums), dump(t, checked[0].sums))
	}
	if skippedBytes[0]*2 > checkedBytes[0] {
		t.Errorf("a summary without the key check read %d bytes, with it %d; want less than half", skippedBytes[0], checkedBytes[0])
	}
	if checkedBytes[1] != skippedBytes[1] {
		t.Errorf("a second summary read %d bytes, and %d without the key check; want the same", checkedBytes[1], skippedBytes[1])
	}
}

// TestSummarizeTrustKeyOrderPlansOnce: a cold summary without the key check
// reads the offset indexes of its values as often as one bare SeekParquet
// fold of the same columns over checked parts, which plans them once.
func TestSummarizeTrustKeyOrderPlansOnce(t *testing.T) {
	dir := write(t, fixture{id: reader.S3ObjectsV1, rows: markerObjects(), groupRows: 32})
	indexes := valueIndexes(t, dir, "size", "last_modified")

	bare, bareSrc := cold(t, dir)
	for i := range bare.sp.Metadata().Parts {
		if _, err := bare.sp.Columns(t.Context(), i, nil); err != nil {
			t.Fatal(err)
		}
	}
	all, err := bare.sp.Plan(t.Context(), []seekparquet.Selection{{}}, nil, nil)
	if err != nil {
		t.Fatal(err)
	}
	count := seekparquet.Fold[struct{}]{
		Columns: []string{"size", "last_modified"},
		Add:     func(*struct{}, *seekparquet.ValueBatch) error { return nil },
		Merge:   func(_, _ *struct{}) {},
	}
	if _, err := seekparquet.FoldRows(t.Context(), bare.sp, all.InputRowSpans(), count, seekparquet.FoldOptions{Workers: 1}, nil); err != nil {
		t.Fatal(err)
	}

	inv, src := cold(t, dir)
	if _, _, err := inv.Summarize(t.Context(), []listing.Target{{Subtree: true}}, listing.SummaryOptions{TrustKeyOrder: true, Workers: 1}); err != nil {
		t.Fatal(err)
	}
	for _, r := range indexes {
		if got, want := src.ranges[r], bareSrc.ranges[r]; got != want || want == 0 {
			t.Errorf("%+v read %d times, by one fold %d", r, got, want)
		}
	}
}

// valueIndexes returns where the offset index of each row group's columns lie
// in the dataset in dir.
func valueIndexes(t *testing.T, dir string, columns ...string) []fileRange {
	t.Helper()
	files, err := filepath.Glob(filepath.Join(dir, "data", "*.parquet"))
	if err != nil {
		t.Fatal(err)
	}
	var found []fileRange
	for _, name := range files {
		b, err := os.ReadFile(name)
		if err != nil {
			t.Fatal(err)
		}
		f, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
		if err != nil {
			t.Fatal(err)
		}
		for _, g := range f.Metadata().RowGroups {
			for _, c := range g.Columns {
				if slices.Contains(columns, c.MetaData.PathInSchema[0]) {
					found = append(found, fileRange{"data/" + filepath.Base(name), c.OffsetIndexOffset, int64(c.OffsetIndexLength)})
				}
			}
		}
	}
	return found
}

// TestPartsUnder: the parts that hold a row of spans in any order, however
// they overlap, each once and in order.
func TestPartsUnder(t *testing.T) {
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: markerObjects(), groupRows: 32}))
	parts := inv.sp.Metadata().Parts
	span := func(keys ...seekparquet.Span) []seekparquet.RowSpan {
		var spans []seekparquet.RowSpan
		for _, k := range keys {
			plan, err := inv.sp.Plan(t.Context(), []seekparquet.Selection{{Span: k}}, nil, nil)
			if err != nil {
				t.Fatal(err)
			}
			spans = append(spans, plan.InputRowSpans()...)
		}
		return spans
	}
	all, first, last := seekparquet.Span{}, seekparquet.KeySpan(parts[0].MaxKey), seekparquet.KeySpan(parts[len(parts)-1].MinKey)
	none := seekparquet.KeySpan([]byte("absent"))
	every := make([]int, len(parts))
	for i := range every {
		every[i] = i
	}
	for _, c := range []struct {
		spans []seekparquet.RowSpan
		want  []int
	}{
		{span(all, first, all, last), every},
		{span(last, first, last), []int{0, len(parts) - 1}},
		{span(none), nil},
		{nil, nil},
	} {
		if got := partsUnder(parts, c.spans); len(parts) < 2 || !slices.Equal(got, c.want) {
			t.Errorf("of %d parts: %v, want %v", len(parts), got, c.want)
		}
	}
}

// TestSummarizeTrustKeyOrderInvalidKey: keys in order, one of them not the
// UTF-8 its column declares: a summary refuses them, and one that trusts the
// keys counts them.
func TestSummarizeTrustKeyOrderInvalidKey(t *testing.T) {
	dir := write(t, fixture{id: reader.S3ObjectsV1, rows: []rec{{key: "a"}, {key: "b"}, {key: "c"}}})
	// Write the part again, as no swath writer does, with "b\xff" for "b".
	part := filepath.Join(dir, "data", "part-00000.parquet")
	b, err := os.ReadFile(part)
	if err != nil {
		t.Fatal(err)
	}
	f, err := parquet.OpenFile(bytes.NewReader(b), int64(len(b)))
	if err != nil {
		t.Fatal(err)
	}
	rows := make([]parquet.Row, 3)
	if n, err := f.RowGroups()[0].Rows().ReadRows(rows); n != 3 {
		t.Fatalf("%d rows, %v", n, err)
	}
	key, _ := f.Schema().Lookup("key")
	rows[1][key.ColumnIndex] = parquet.ByteArrayValue([]byte("b\xff")).Level(0, 0, key.ColumnIndex)
	var out bytes.Buffer
	w := parquet.NewWriter(&out, f.Schema(), parquet.SortingWriterConfig(parquet.SortingColumns(parquet.Ascending("key"))))
	for _, kv := range f.Metadata().KeyValueMetadata {
		w.SetKeyValueMetadata(kv.Key, kv.Value)
	}
	if _, err := w.WriteRows(rows); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(w.Close(), os.WriteFile(part, out.Bytes(), 0o644)); err != nil {
		t.Fatal(err)
	}
	manifest := filepath.Join(dir, "manifest.json")
	m, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	m = bytes.Replace(m, fmt.Appendf(nil, `"bytes": %d`, len(b)), fmt.Appendf(nil, `"bytes": %d`, out.Len()), 1)
	if err := os.WriteFile(manifest, m, 0o644); err != nil {
		t.Fatal(err)
	}

	targets := []listing.Target{{Subtree: true}}
	inv, _ := cold(t, dir)
	if _, _, err := inv.Summarize(t.Context(), targets, listing.SummaryOptions{}); !errors.Is(err, listing.ErrInvalidPage) {
		t.Errorf("checking the keys: %v, want ErrInvalidPage", err)
	}
	inv, _ = cold(t, dir)
	sums, _, err := inv.Summarize(t.Context(), targets, listing.SummaryOptions{TrustKeyOrder: true})
	if err != nil || sums[0].Entries != 3 {
		t.Errorf("trusting them: %+v, %v; want 3 entries", sums, err)
	}
}
