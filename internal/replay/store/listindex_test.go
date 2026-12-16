// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/replay/legacy"
)

type wideRow struct {
	Key  string `parquet:"key"`
	Size int64  `parquet:"size"`
}

// writeWide writes a SeekParquet dataset of dirs directories of perDir keys
// each under p####/, some with a nested directory, and a few root keys,
// in pages of 50 rows: every directory spans several key pages.
func writeWide(t *testing.T, dirs, perDir int) string {
	t.Helper()
	var rows []wideRow
	for d := range dirs {
		for i := range perDir {
			key := fmt.Sprintf("p%04d/obj%05d", d, i)
			if d%3 == 0 && i%4 == 0 {
				key = fmt.Sprintf("p%04d/sub/obj%05d", d, i)
			}
			rows = append(rows, wideRow{Key: key, Size: int64(i)})
		}
	}
	for i := range 20 {
		rows = append(rows, wideRow{Key: fmt.Sprintf("root%03d", i), Size: int64(i)})
	}
	slices.SortFunc(rows, func(a, b wideRow) int { return strings.Compare(a.Key, b.Key) })
	half := len(rows) / 2
	return writeSeek(t, "swath-replay/objects/v1", 50, partOf(rows[:half]), partOf(rows[half:]))
}

// rollupWalk pages a "/" rollup scoped to prefix to its end, limit entries
// a page, resuming after each page's last entry as the S3 route does, and
// returns every page's entries and stats.
func rollupWalk(t *testing.T, s *Sorted, prefix string, limit int) ([][]legacy.Entry, []RollupStats) {
	t.Helper()
	var stats []RollupStats
	s.SetMeters(Meters{Rollup: func(st RollupStats) { stats = append(stats, st) }})
	defer s.SetMeters(Meters{})
	var pages [][]legacy.Entry
	var from []byte
	for {
		entries, ok, err := s.RollupRows(context.Background(), from, false, nil, []byte(prefix), []byte("/"), limit, nil, true)
		if err != nil || !ok {
			t.Fatalf("rollup %q from %q: ok %v, %v", prefix, from, ok, err)
		}
		if len(entries) > limit {
			entries = entries[:limit]
		}
		pages = append(pages, entries)
		if len(entries) < limit {
			return pages, stats
		}
		last := entries[len(entries)-1]
		if last.Row != nil {
			from = last.Row.Key
		} else {
			from = last.CommonPrefix
		}
	}
}

// TestListIndexRollupsMatchAndSkipKeyPages: over a SeekParquet dataset
// whose directories each span several key pages, the list index built at
// open answers every rollup page with the same entries as the store
// without it, and decodes O(1) key pages a page rather than one or more
// per common prefix emitted.
func TestListIndexRollupsMatchAndSkipKeyPages(t *testing.T) {
	dir := writeWide(t, 300, 400)
	open := func(li ListIndex) *Sorted {
		st, meta, err := Open(context.Background(), dir, Options{Readers: 1, ListIndex: li})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		if want := ListIndexOff; li.Off && meta.ListIndex.State != want {
			t.Fatalf("list index %+v, want %s", meta.ListIndex, want)
		}
		return st.(*Sorted)
	}
	on, off := open(ListIndex{}), open(ListIndex{Off: true})
	b := on.ListIndex()
	if b.State != ListIndexBuilt || b.Err != nil || b.Stats.GroupsIndexed == 0 || b.Stats.Entries == 0 || b.Stats.Pages == 0 ||
		!b.Stats.HasIndex || b.Stats.OptionsMismatch || b.MaxBytes != DefaultListIndexMaxBytes || b.Workers != DefaultListIndexWorkers() {
		t.Fatalf("list index build %+v", b)
	}
	for _, tc := range []struct {
		prefix string
		limit  int
	}{{"", 100}, {"", 1000}, {"p0003/", 30}, {"p01", 7}} {
		gotOn, statsOn := rollupWalk(t, on, tc.prefix, tc.limit)
		gotOff, statsOff := rollupWalk(t, off, tc.prefix, tc.limit)
		if !reflect.DeepEqual(gotOn, gotOff) {
			t.Fatalf("prefix %q limit %d: entries differ with the index on and off", tc.prefix, tc.limit)
		}
		var skips, declines int64
		for _, st := range statsOn {
			skips += st.ListIndex.Skips
			declines += st.ListIndex.MissingGroup + st.ListIndex.DensePage + st.ListIndex.UnsafeRun
		}
		for _, st := range statsOff {
			if st.ListIndex != (ListIndexReads{}) {
				t.Fatalf("index counts without an index: %+v", st.ListIndex)
			}
		}
		if tc.prefix == "" {
			// A root page of limit common prefixes, each over several
			// key pages: off decodes at least one page a prefix, on a
			// bounded handful.
			if skips == 0 {
				t.Fatalf("limit %d: no skips through the index (declines %d)", tc.limit, declines)
			}
			for i := range statsOn {
				if n := statsOn[i].PagesDecoded; n > 6 {
					t.Errorf("limit %d page %d: %d key pages decoded with the index", tc.limit, i, n)
				}
				if n := statsOff[i].PagesDecoded; i < len(statsOff)-1 && n < int64(tc.limit) {
					t.Errorf("limit %d page %d: %d key pages decoded without the index, want at least %d", tc.limit, i, n, tc.limit)
				}
			}
			t.Logf("limit %d: key pages decoded on %v, off %v", tc.limit, pagesOf(statsOn), pagesOf(statsOff))
		}
	}
}

func pagesOf(stats []RollupStats) []int64 {
	out := make([]int64, len(stats))
	for i := range stats {
		out[i] = stats[i].PagesDecoded
	}
	return out
}

// TestListIndexBuildFailureServes: a build that fails (here a negative
// budget the module refuses) is recorded, and the store serves without the
// index; a Java-era fixture has none.
func TestListIndexBuildFailureServes(t *testing.T) {
	dir := writeWide(t, 20, 120)
	st, meta, err := Open(context.Background(), dir, Options{Readers: 1, ListIndex: ListIndex{MaxBytes: -1}})
	if err != nil {
		t.Fatal(err)
	}
	defer st.Close()
	if meta.ListIndex.State != ListIndexFailed || meta.ListIndex.Err == nil {
		t.Fatalf("list index %+v", meta.ListIndex)
	}
	pages, stats := rollupWalk(t, st.(*Sorted), "", 10)
	if n := len(slices.Concat(pages...)); n != 40 || stats[0].ListIndex != (ListIndexReads{}) {
		t.Fatalf("%d entries, stats %+v", n, stats[0])
	}

	legacyDir := writeJavaEra(t, t.TempDir(), fixtureKeys(500), 1, 100)
	for _, li := range []ListIndex{{}, {Off: true}} {
		st, meta, err := Open(context.Background(), legacyDir, Options{Readers: 1, ListIndex: li})
		if err != nil {
			t.Fatal(err)
		}
		want := ListIndexUnsupported
		if li.Off {
			want = ListIndexOff
		}
		if meta.ListIndex.State != want || st.(*Sorted).ListIndex().State != want {
			t.Fatalf("java-era list index %+v, want %s", meta.ListIndex, want)
		}
		_ = st.Close()
	}
}

// faultSource opens a dataset's files from dir. Once armed, its next read
// fails with errInjected (fail) or cancels the build's context and then
// reads (cancel).
type faultSource struct {
	dir          string
	fail, cancel atomic.Bool
	stop         context.CancelFunc
}

var errInjected = errors.New("injected storage failure")

type faultFile struct {
	*os.File
	size int64
	src  *faultSource
}

func (s *faultSource) Open(_ context.Context, path string) (seekparquet.SourceFile, error) {
	f, err := os.Open(filepath.Join(s.dir, filepath.FromSlash(path)))
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	return &faultFile{File: f, size: info.Size(), src: s}, nil
}

func (f *faultFile) Size() int64 { return f.size }

func (f *faultFile) ReadAt(p []byte, off int64) (int, error) {
	if f.src.fail.Swap(false) {
		return 0, errInjected
	}
	if f.src.cancel.Swap(false) {
		f.src.stop()
	}
	return f.File.ReadAt(p, off)
}

// TestListIndexBuildStorageFailureAndCancellation: a storage failure during
// the build, after Verify, is recorded as a failed build with no retained
// index, and the dataset's reads still succeed without it; a cancellation
// during a build read is returned, so open fails rather than serving.
func TestListIndexBuildStorageFailureAndCancellation(t *testing.T) {
	dir := writeWide(t, 20, 120)
	for _, cancelled := range []bool{false, true} {
		ctx, stop := context.WithCancel(context.Background())
		src := &faultSource{dir: dir, stop: stop}
		d, err := seekparquet.OpenDataset(ctx, src, seekparquet.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if err := d.Verify(ctx, nil); err != nil {
			t.Fatal(err)
		}
		if cancelled {
			src.cancel.Store(true)
		} else {
			src.fail.Store(true)
		}
		b, err := (&seekReader{d: d}).buildListIndex(ctx, ListIndex{Workers: 1})
		switch {
		case cancelled:
			if !errors.Is(err, context.Canceled) {
				t.Errorf("cancelled build: %+v, %v", b, err)
			}
		case err != nil || b.State != ListIndexFailed || !errors.Is(b.Err, errInjected) || b.Stats.HasIndex || b.Stats.Entries != 0 || b.Stats.Bytes != 0:
			t.Errorf("failed build: %+v, %v", b, err)
		default:
			var st seekparquet.ReadStats
			got, err := d.List(context.Background(), seekparquet.ListQuery{Delimiter: '/', Limit: 1000}, &st)
			if err != nil || len(got) != 40 || st.ListIndexSkips != 0 {
				t.Errorf("read after a failed build: %d entries, %+v, %v", len(got), st, err)
			}
		}
		stop()
		if err := d.Close(); err != nil {
			t.Fatal(err)
		}
	}
}

// TestFixtureListingsReadNoPageAhead: the store opens a SeekParquet
// fixture without speculation (localReads), so a delimited listing reads
// no key page ahead of its scan; the same listing over the same files
// opened with the module's default policy, which treats the Source as
// remote, reads pages ahead, and both answer alike.
func TestFixtureListingsReadNoPageAhead(t *testing.T) {
	dir := writeWide(t, 300, 400)
	st, _, err := Open(context.Background(), dir, Options{Readers: 1, ListIndex: ListIndex{Off: true}})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	served := st.(*Sorted).reader.(*seekReader).d

	files := legacy.NewFileCache(16)
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = root.Close() })
	src := &cachedSource{root: root, dir: dir, files: files, opened: map[string]*legacy.CachedFile{}}
	remote, err := seekparquet.OpenDataset(context.Background(), src, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = remote.Close() })

	list := seekparquet.ListQuery{Delimiter: '/', Limit: 1000}
	var servedStats, remoteStats seekparquet.ReadStats
	got, err := served.List(context.Background(), list, &servedStats)
	if err != nil {
		t.Fatal(err)
	}
	want, err := remote.List(context.Background(), list, &remoteStats)
	if err != nil {
		t.Fatal(err)
	}
	names := func(entries []seekparquet.ListEntry) []string {
		var out []string
		for _, e := range entries {
			if e.Row != nil {
				out = append(out, string(e.Row.Key))
			} else {
				out = append(out, string(e.CommonPrefix))
			}
		}
		return out
	}
	if len(got) != 320 || !slices.Equal(names(got), names(want)) {
		t.Fatalf("listing: %d entries, the default policy's %d", len(got), len(want))
	}
	if servedStats.ReadAheadReads != 0 || remoteStats.ReadAheadReads == 0 {
		t.Fatalf("pages read ahead: %d served, %d with the default policy (want 0 and some)", servedStats.ReadAheadReads, remoteStats.ReadAheadReads)
	}
}

// TestListIndexDensePages: over a tree of many small directories, where
// every key page holds more directory changes than the default indexes,
// the default index declines the skips across those pages (dense_page)
// and decodes them; with MaxChangesPerPage raised it indexes them and
// skips every common prefix through the index. The entries are the same
// as without an index either way, and the raised build retains more.
func TestListIndexDensePages(t *testing.T) {
	var rows []wideRow
	for d := range 40 {
		for s := range 50 {
			for i := range 3 {
				rows = append(rows, wideRow{Key: fmt.Sprintf("p%02d/s%03d/obj%d", d, s, i), Size: int64(i)})
			}
		}
	}
	dir := writeSeek(t, "swath-replay/objects/v1", 50, partOf(rows))
	open := func(li ListIndex) *Sorted {
		st, _, err := Open(context.Background(), dir, Options{Readers: 1, ListIndex: li})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		return st.(*Sorted)
	}
	off, dflt, dense := open(ListIndex{Off: true}), open(ListIndex{}), open(ListIndex{MaxChangesPerPage: 1000})
	if b := dflt.ListIndex(); b.MaxChangesPerPage != DefaultListIndexMaxChangesPerPage || !b.Stats.HasIndex {
		t.Fatalf("default build %+v", b)
	}
	if b, d := dense.ListIndex(), dflt.ListIndex(); b.MaxChangesPerPage != 1000 || b.Stats.Entries <= d.Stats.Entries || b.Stats.Bytes <= d.Stats.Bytes {
		t.Fatalf("raised build %+v, default %+v", b, d)
	}
	total := func(stats []RollupStats) (skips, dense int64) {
		for _, st := range stats {
			skips += st.ListIndex.Skips
			dense += st.ListIndex.DensePage
		}
		return skips, dense
	}
	for _, prefix := range []string{"", "p07/", "p3"} {
		want, _ := rollupWalk(t, off, prefix, 100)
		got, stats := rollupWalk(t, dflt, prefix, 100)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("prefix %q: the default index's entries differ from none", prefix)
		}
		if _, declined := total(stats); prefix == "p07/" && declined == 0 {
			t.Errorf("prefix %q: the default index declined no dense page", prefix)
		}
		got, stats = rollupWalk(t, dense, prefix, 100)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("prefix %q: the raised index's entries differ from none", prefix)
		}
		if skips, declined := total(stats); declined != 0 || prefix == "p07/" && skips < 49 {
			t.Errorf("prefix %q: raised index skipped %d, declined %d dense pages", prefix, skips, declined)
		}
	}
}

// TestListIndexBudgetExhausted: a build that runs out of budget stops at
// the first row group that does not fit. With nothing admitted it retains
// nothing (has_index false), counts as skipped only the groups of the
// batch it stopped in, and its listings count no declines at all; with
// some admitted, the listings skip through the indexed groups and count a
// missing_group decline where they cross an omitted one. The entries are
// those of a store without an index either way.
func TestListIndexBudgetExhausted(t *testing.T) {
	dir := writeWide(t, 300, 400) // two parts of one row group each
	open := func(li ListIndex) (*Sorted, Metadata) {
		st, meta, err := Open(context.Background(), dir, Options{Readers: 1, ListIndex: li})
		if err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = st.Close() })
		return st.(*Sorted), meta
	}
	off, meta := open(ListIndex{Off: true})
	if meta.RowGroups != 2 {
		t.Fatalf("fixture has %d row groups, the test wants 2", meta.RowGroups)
	}
	want, _ := rollupWalk(t, off, "", 100)
	for _, c := range []struct {
		name             string
		maxBytes         int64
		indexed, skipped int64
	}{
		// The first group does not fit: the build stops there, and the
		// second group is neither indexed nor counted.
		{"empty", 300, 0, 1},
		{"partial", 20_000, 1, 1},
	} {
		s, _ := open(ListIndex{MaxBytes: c.maxBytes, Workers: 1, MaxChangesPerPage: 1000})
		b := s.ListIndex()
		if b.State != ListIndexBuilt || !b.Stats.BudgetExhausted || b.Stats.GroupsIndexed != c.indexed || b.Stats.HasIndex != (c.indexed > 0) ||
			b.Stats.GroupsSkipped != c.skipped || (c.indexed == 0) != (b.Stats.Bytes == 0) {
			t.Fatalf("%s: build %+v", c.name, b)
		}
		got, stats := rollupWalk(t, s, "", 100)
		if !reflect.DeepEqual(got, want) {
			t.Fatalf("%s: entries differ from a store without an index", c.name)
		}
		var skips, missing, other int64
		for _, st := range stats {
			skips += st.ListIndex.Skips
			missing += st.ListIndex.MissingGroup
			other += st.ListIndex.DensePage + st.ListIndex.UnsafeRun
		}
		switch {
		case c.indexed == 0 && (skips != 0 || missing != 0 || other != 0):
			t.Errorf("%s: skips %d, missing_group %d, other declines %d; want none", c.name, skips, missing, other)
		case c.indexed > 0 && (skips == 0 || missing == 0):
			t.Errorf("%s: skips %d, missing_group %d; want some of each", c.name, skips, missing)
		}
	}
}
