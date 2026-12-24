// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"reflect"
	"runtime"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// heldReads is the dataset in a directory, whose reads wait, once hold is
// called, until the next release, and are counted as they wait.
type heldReads struct {
	root    *os.Root
	mu      sync.Mutex
	gate    chan struct{}
	waiting int
}

func (h *heldReads) Open(_ context.Context, path string) (seekparquet.SourceFile, error) {
	f, err := h.root.Open(path)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		return nil, errors.Join(err, f.Close())
	}
	return heldFile{File: f, size: info.Size(), reads: h}, nil
}

func (h *heldReads) hold() {
	h.mu.Lock()
	defer h.mu.Unlock()
	h.gate = make(chan struct{})
}

// release lets the reads that wait go on, holds those after them, and
// returns how many waited.
func (h *heldReads) release() int {
	h.mu.Lock()
	defer h.mu.Unlock()
	close(h.gate)
	h.gate = make(chan struct{})
	waited := h.waiting
	h.waiting = 0
	return waited
}

func (h *heldReads) wait() {
	h.mu.Lock()
	gate := h.gate
	if gate != nil {
		h.waiting++
	}
	h.mu.Unlock()
	if gate != nil {
		<-gate
	}
}

// heldFile is a file of heldReads.
type heldFile struct {
	*os.File
	size  int64
	reads *heldReads
}

func (f heldFile) Size() int64 { return f.size }

// ReadRanges serves the reads one worker asks of the file together, and
// waits once for them all.
func (f heldFile) ReadRanges(_ context.Context, ranges []seekparquet.ReadRange) error {
	f.reads.wait()
	for _, r := range ranges {
		if _, err := f.ReadAt(r.Buf, r.Off); err != nil {
			return err
		}
	}
	return nil
}

// answer is all that Summarize returns.
type answer struct {
	sums     []listing.TargetSummary
	evidence listing.Evidence
	err      error
}

// summarizeHeld opens the dataset in dir and summarizes targets, holding
// the reads each time until no worker can go on. It returns the answer and
// the most workers held at once, each of which then has rows to count. The
// dataset is to have one part, so that a worker waits in one ReadRanges at
// a time.
func summarizeHeld(t *testing.T, dir string, targets []listing.Target, opts listing.SummaryOptions) (got answer, held int) {
	t.Helper()
	synctest.Test(t, func(t *testing.T) {
		root, err := os.OpenRoot(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()
		reads := &heldReads{root: root}
		dataset, err := reader.Open(t.Context(), reads, seekparquet.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer dataset.Close()
		if err := dataset.CheckSchema(t.Context()); err != nil {
			t.Fatal(err)
		}
		inv, err := Open(dataset)
		if err != nil {
			t.Fatal(err)
		}
		// A first summary leaves only the targets' own entries, read one
		// after another, and the count to read of the next.
		first := opts
		first.Workers = 1
		if _, _, err := inv.Summarize(t.Context(), targets, first); err != nil {
			t.Fatal(err)
		}

		reads.hold()
		answered := make(chan answer, 1)
		go func() {
			sums, evidence, err := inv.Summarize(t.Context(), targets, opts)
			answered <- answer{sums, evidence, err}
		}()
		for waited := -1; waited != 0; held = max(held, waited) {
			synctest.Wait()
			waited = reads.release()
		}
		got = <-answered
	})
	return got, held
}

// TestSummarizeWorkers holds the reads of a summary's count until no
// worker can go on, and counts the workers held: as many as
// SummaryOptions.Workers, and one for each processor for zero.
func TestSummarizeWorkers(t *testing.T) {
	const processors = 3
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(processors))

	// More row groups than any case shares among its workers.
	rows := make([]rec, 5000)
	for i := range rows {
		rows[i] = rec{key: fmt.Sprintf("k/%06d", i), size: ptr(int64(2))}
	}
	dir := write(t, fixture{id: reader.S3ObjectsV1, rows: rows, groupRows: 64, partBytes: 1 << 30})
	targets := []listing.Target{{Subtree: true}}
	for _, test := range []struct{ workers, want int }{{0, processors}, {1, 1}, {2, 2}, {5, 5}} {
		got, held := summarizeHeld(t, dir, targets, listing.SummaryOptions{Workers: test.workers})
		if got.err != nil {
			t.Fatal(got.err)
		}
		if held != test.want {
			t.Errorf("Workers %d: %d workers read at once, want %d", test.workers, held, test.want)
		}
		if sum := got.sums[0]; sum.Entries != 5000 || sum.Bytes == nil || *sum.Bytes != 10000 {
			t.Errorf("Workers %d: %d entries of %v bytes, want 5000 of 10000", test.workers, sum.Entries, deref(sum.Bytes))
		}
	}
}

// workersObjects are objects whose groups, newest times, missing values
// and overflows are spread over many row groups of 64 rows, so that every
// worker of a summary has a share of each. Cycles of 5 and 3 rows make the
// group a row group starts with vary.
func workersObjects() []rec {
	late := ptr(base.Add(time.Hour))
	var rs []rec
	for i := range 1000 {
		r := []rec{
			{size: ptr[int64](100), class: ptr("STANDARD")},
			{size: ptr[int64](1), class: ptr("GLACIER")},
			{size: ptr[int64](1)},
			{size: ptr[int64](1), class: ptr("STANDARD")},
			{size: ptr[int64](100), class: ptr("GLACIER")},
		}[i%5]
		r.key, r.modified = fmt.Sprintf("dated/%05d", i), ptr(base)
		if i%10 < 4 { // never a GLACIER of 100
			r.modified = late
		}
		rs = append(rs, r)
	}
	for i := range 500 {
		r := []rec{
			{},
			{size: ptr[int64](1), class: ptr("STANDARD")},
			{size: ptr[int64](1), class: ptr("STANDARD"), modified: ptr(base)},
			{size: ptr[int64](1), class: ptr("STANDARD"), modified: ptr(base)},
			{size: ptr[int64](100), class: ptr("GLACIER"), modified: ptr(base)},
		}[i%5]
		r.key = fmt.Sprintf("missing/%05d", i)
		rs = append(rs, r)
	}
	// 256 sizes of 1<<55 overflow, so all 300 do; the share of one of many
	// workers does not, and merging the shares is to find it.
	for i := range 900 {
		r := []rec{
			{key: fmt.Sprintf("over/%05d", i), size: ptr[int64](1 << 55), class: ptr("COLD")},
			{key: fmt.Sprintf("over/%05d", i), size: ptr[int64](1 << 54), class: ptr("WARM")},
			{key: fmt.Sprintf("over/%05d/", i), size: ptr[int64](0), class: ptr("WARM")},
		}[i%3]
		r.modified = ptr(base)
		rs = append(rs, r)
	}
	return rs
}

// workersTree is a local tree whose files' space on disk is missing for
// some under a/ and overflows under b/.
func workersTree() []rec {
	rs := []rec{{key: "a/", kind: "dir"}}
	for i := range 600 {
		r := rec{key: fmt.Sprintf("a/%05d", i), kind: "file", size: ptr[int64](1), alloc: ptr[int64](4096), modified: ptr(base)}
		if i%3 == 0 {
			r.alloc = nil
		}
		rs = append(rs, r)
	}
	rs = append(rs, rec{key: "b/", kind: "dir"})
	for i := range 600 {
		rs = append(rs, rec{key: fmt.Sprintf("b/%05d", i), kind: "file", size: ptr[int64](100), alloc: ptr[int64](1 << 55), modified: ptr(base.Add(time.Hour))})
	}
	return rs
}

// TestSummarizeSameForAnyWorkers: the whole answer is the same for one
// worker, two, many and the default, each of them counting rows, on groups
// met in any order, newest times that tie, missing values and sums that
// overflow, in overlapping targets that start and end inside a row group.
// One worker's totals and groups are the literal ones.
func TestSummarizeSameForAnyWorkers(t *testing.T) {
	const processors = 3
	defer runtime.GOMAXPROCS(runtime.GOMAXPROCS(processors))

	early, late := ptr(base), ptr(base.Add(time.Hour))
	// objects are the totals of n objects whose sizes sum to bytes.
	objects := func(n, bytes int64, newest *time.Time) listing.Totals {
		return listing.Totals{Entries: n, Bytes: ptr(bytes), KnownBytes: ptr(bytes), AllocatedMissing: n, Newest: newest}
	}
	group := func(class *string, band int, totals listing.Totals) listing.Group {
		return listing.Group{StorageClass: class, SizeBand: band, Totals: totals}
	}
	cold, glacier, standard, warm := ptr("COLD"), ptr("GLACIER"), ptr("STANDARD"), ptr("WARM")
	unsized := group(nil, -1, listing.Totals{Entries: 100, SizeMissing: 100, AllocatedMissing: 100})
	overflowed := group(cold, 1, listing.Totals{Entries: 300, BytesOverflow: true, AllocatedMissing: 300, Newest: early})
	markers := group(warm, 0, objects(300, 0, early))
	markers.FolderMarkers = 300
	large := group(warm, 1, objects(300, 5404319552844595200, early)) // 300 << 54

	type want struct {
		target listing.Target
		totals listing.Totals
		groups []listing.Group
	}
	under := func(key string) listing.Target { return listing.Target{Key: []byte(key), Subtree: true} }
	for _, c := range []struct {
		id    reader.SchemaID
		rows  []rec
		split listing.Split
		wants []want
	}{
		{reader.S3ObjectsV1, workersObjects(), listing.Split{StorageClass: true, SizeBounds: []int64{10}}, []want{
			{under(""), listing.Totals{Entries: 2400, SizeMissing: 100, BytesOverflow: true, AllocatedMissing: 2400, FolderMarkers: 300}, []listing.Group{
				unsized,
				group(nil, 0, objects(200, 200, late)),
				overflowed,
				group(glacier, 0, objects(200, 200, late)),
				group(glacier, 1, objects(300, 30000, early)),
				group(standard, 0, objects(500, 500, nil)),
				group(standard, 1, objects(200, 20000, late)),
				markers,
				large,
			}},
			{under("dated/"), objects(1000, 40600, late), []listing.Group{
				group(nil, 0, objects(200, 200, late)),
				group(glacier, 0, objects(200, 200, late)),
				group(glacier, 1, objects(200, 20000, early)),
				group(standard, 0, objects(200, 200, late)),
				group(standard, 1, objects(200, 20000, late)),
			}},
			{under("dated/005"), objects(100, 4060, late), []listing.Group{
				group(nil, 0, objects(20, 20, late)),
				group(glacier, 0, objects(20, 20, late)),
				group(glacier, 1, objects(20, 2000, early)),
				group(standard, 0, objects(20, 20, late)),
				group(standard, 1, objects(20, 2000, late)),
			}},
			{under("missing/"), listing.Totals{Entries: 500, KnownBytes: ptr[int64](10300), SizeMissing: 100, AllocatedMissing: 500}, []listing.Group{
				unsized,
				group(glacier, 1, objects(100, 10000, early)),
				group(standard, 0, objects(300, 300, nil)),
			}},
			{under("over/"), listing.Totals{Entries: 900, BytesOverflow: true, AllocatedMissing: 900, Newest: early, FolderMarkers: 300}, []listing.Group{
				overflowed,
				markers,
				large,
			}},
			{listing.Target{Key: []byte("dated/00000")}, objects(1, 100, late), []listing.Group{group(standard, 1, objects(1, 100, late))}},
			{under("absent/"), listing.Totals{Bytes: ptr[int64](0), KnownBytes: ptr[int64](0), AllocatedBytes: ptr[int64](0), KnownAllocatedBytes: ptr[int64](0)}, nil},
		}},
		{reader.LocalV1, workersTree(), listing.Split{SizeBounds: []int64{10}}, func() []want {
			a := listing.Totals{Entries: 600, Bytes: ptr[int64](600), KnownBytes: ptr[int64](600),
				KnownAllocatedBytes: ptr[int64](1638400), AllocatedMissing: 200, Newest: early}
			b := listing.Totals{Entries: 600, Bytes: ptr[int64](60000), KnownBytes: ptr[int64](60000), AllocatedOverflow: true, Newest: late}
			all := listing.Totals{Entries: 1200, Bytes: ptr[int64](60600), KnownBytes: ptr[int64](60600),
				AllocatedMissing: 200, AllocatedOverflow: true, Newest: late}
			return []want{
				{under(""), all, []listing.Group{group(nil, 0, a), group(nil, 1, b)}},
				{under("a/"), a, []listing.Group{group(nil, 0, a)}},
				{under("b/"), b, []listing.Group{group(nil, 1, b)}},
			}
		}()},
	} {
		// One part of more row groups than the most workers.
		dir := write(t, fixture{id: c.id, rows: c.rows, groupRows: 64, partBytes: 1 << 30})
		var targets []listing.Target
		for _, w := range c.wants {
			targets = append(targets, w.target)
		}
		// Without a split, one group holds the missing values and the overflow.
		for _, split := range []listing.Split{{}, c.split} {
			opts := listing.SummaryOptions{Split: split, CountFolderMarkers: true}
			var one answer
			for _, test := range []struct{ workers, held int }{{1, 1}, {2, 2}, {8, 8}, {0, processors}} {
				opts.Workers = test.workers
				got, held := summarizeHeld(t, dir, targets, opts)
				if got.err != nil || len(got.sums) != len(targets) {
					t.Fatalf("%s %+v, Workers %d: %d summaries, %v", c.id, split, test.workers, len(got.sums), got.err)
				}
				if held != test.held {
					t.Errorf("%s %+v, Workers %d: %d workers counted, want %d", c.id, split, test.workers, held, test.held)
				}
				if test.workers != 1 {
					for i := range targets {
						if !reflect.DeepEqual(got.sums[i], one.sums[i]) {
							t.Errorf("%s %+v, Workers %d: %q: %s, with one worker %s", c.id, split, test.workers, targets[i].Key, dump(t, got.sums[i]), dump(t, one.sums[i]))
						}
					}
					if !reflect.DeepEqual(got.evidence, one.evidence) {
						t.Errorf("%s %+v, Workers %d: evidence %s, with one worker %s", c.id, split, test.workers, dump(t, got.evidence), dump(t, one.evidence))
					}
					continue
				}

				one = got
				for i, w := range c.wants {
					if s := got.sums[i]; !reflect.DeepEqual(s.Totals, w.totals) {
						t.Errorf("%s %+v: %q: totals %s, want %s", c.id, split, w.target.Key, dump(t, s.Totals), dump(t, w.totals))
					}
					groups := w.groups
					if !divides(split) {
						groups = nil
					}
					if s := got.sums[i]; !reflect.DeepEqual(s.Groups, groups) {
						t.Errorf("%s %+v: %q: groups %s, want %s", c.id, split, w.target.Key, dump(t, s.Groups), dump(t, groups))
					}
				}
			}
		}
	}
}

// dump shows v with the values its pointers point to.
func dump(t *testing.T, v any) string {
	t.Helper()
	b, err := json.Marshal(v)
	if err != nil {
		t.Fatal(err)
	}
	return string(b)
}
