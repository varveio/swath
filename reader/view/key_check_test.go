// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"fmt"
	"reflect"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// summarizeCold opens the dataset in dir, no part of it checked, and
// summarizes targets twice: it returns the answers and the bytes each read
// of the parts and the manifest.
func summarizeCold(t *testing.T, dir string, targets []listing.Target, opts listing.SummaryOptions) (answers [2]answer, bytes [2]int64) {
	t.Helper()
	src := &countingSource{dir: dir, read: map[string]int64{}}
	total := func() (n int64) {
		src.mu.Lock()
		defer src.mu.Unlock()
		for _, read := range src.read {
			n += read
		}
		return n
	}
	// The smallest tail read, so that it holds no page by chance.
	d, err := reader.Open(t.Context(), src, seekparquet.OpenOptions{Read: seekparquet.ReadPolicy{MetadataPrefetchBytes: 8}})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	inv, err := Open(d)
	if err != nil {
		t.Fatal(err)
	}
	for i := range answers {
		before := total()
		a := &answers[i]
		if a.sums, a.evidence, a.err = inv.Summarize(t.Context(), targets, opts); a.err != nil {
			t.Fatal(a.err)
		}
		bytes[i] = total() - before
	}
	return answers, bytes
}

// TestSummarizeTrustKeyOrder: a summary that does not check the keys is the
// one that does, over parts no read had opened, for object and local
// inventories, overlapping, repeated, exact and absent targets, any split,
// kinds and workers, with and without counting folder markers.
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
				for _, workers := range []int{1, 3} {
					opts := listing.SummaryOptions{Kinds: c.kinds, Split: split, CountFolderMarkers: markers, Workers: workers}
					want, _ := summarizeCold(t, dir, c.targets, opts)
					opts.TrustKeyOrder = true
					got, _ := summarizeCold(t, dir, c.targets, opts)
					if !reflect.DeepEqual(got, want) {
						t.Errorf("%s %+v:\n%s, want\n%s", c.id, opts, dump(t, got[0].sums), dump(t, want[0].sums))
					}
					if want[0].sums[1].Entries == 0 || c.id == reader.S3ObjectsV1 && markers != (want[0].sums[1].FolderMarkers > 0) {
						t.Fatalf("%s %+v: the root's totals are %s", c.id, opts, showTotals(want[0].sums[1].Totals))
					}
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
	var keys int64
	for i := range rows {
		// Digits that compress badly, so that the keys are most of the bytes.
		rows[i] = rec{key: fmt.Sprintf("k/%06d/%016x", i, uint64(i+1)*0x9e3779b97f4a7c15), size: ptr(int64(i % 7)), modified: ptr(base)}
		keys += int64(len(rows[i].key))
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
	t.Logf("%d bytes of keys; checked: %d bytes, then %d; not checked: %d, then %d", keys, checkedBytes[0], checkedBytes[1], skippedBytes[0], skippedBytes[1])
	if skippedBytes[0]*2 > checkedBytes[0] {
		t.Errorf("a summary without the key check read %d bytes, with it %d; want less than half", skippedBytes[0], checkedBytes[0])
	}
	if checkedBytes[1] != skippedBytes[1] {
		t.Errorf("a second summary read %d bytes, and %d without the key check; want the same", checkedBytes[1], skippedBytes[1])
	}
}
