// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"container/heap"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"

	"github.com/parquet-go/parquet-go"
	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
)

// The stream path takes the inventory's files as they are: S3 Inventory
// promises no order, but a report's files are usually each sorted and
// together disjoint (shards of the bucket's key space). Each file is read
// and encoded on its own, in parallel, its order checked on every row; the
// runs are then placed by their first keys and their seams checked. What
// is out of order is repaired where it is: a file with a descent is sorted
// in memory, a few runs that overlap (or split a key's versions) are
// merged. Anything wider ends the stream path (importer.FallbackError).

// repairRows is the most rows of one file sorted in memory.
const repairRows = 5_000_000

// StreamStats account the stream path.
type StreamStats struct {
	Files int `json:"files"`
	Runs  int `json:"runs"`
	// SortedInMemory are files whose rows descend somewhere, sorted whole
	// in memory; Clusters the groups of overlapping runs merged, holding
	// MergedRuns runs.
	SortedInMemory int `json:"sorted_in_memory"`
	Clusters       int `json:"clusters_merged"`
	MergedRuns     int `json:"runs_merged"`
	// FooterOverlaps is the files whose key statistics (a Parquet
	// inventory's footers) overlap another's, read before any row; -1
	// when not read.
	FooterOverlaps int `json:"footer_overlaps"`
}

// stream converts every file by the stream path. The runs are removed
// when it fails: auto mode then sorts by range in the same work directory.
func (im *job) stream(ctx context.Context) (_ []*sorted.Run, _ *StreamStats, err error) {
	st := &StreamStats{Files: len(im.inv.Files), FooterOverlaps: -1}
	if im.inv.Format == FormatParquet {
		if n, ok := footerOverlaps(im.inv); ok {
			st.FooterOverlaps = n
			if importer.Widespread(n, len(im.inv.Files)) {
				return nil, st, &importer.FallbackError{Reason: fmt.Sprintf("the footers' key statistics show %d of %d files overlapping", n, len(im.inv.Files))}
			}
		}
	}
	runs := make([]*sorted.Run, len(im.inv.Files))
	defer func() {
		if err != nil {
			for _, r := range runs {
				if r != nil {
					_ = os.RemoveAll(r.Dir)
				}
			}
		}
	}()
	var inMemory atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(im.workers)
	encoders := max(1, im.workers/len(im.inv.Files))
	for i := range im.inv.Files {
		g.Go(func() error {
			r, err := im.streamFile(gctx, i, encoders)
			var oe *importer.OrderError
			if errors.As(err, &oe) && !oe.Repeat {
				im.logf("stream: %s: %v; sorting it in memory", im.inv.Files[i].Key, err)
				r, err = im.sortFile(gctx, i, encoders)
				if err == nil {
					inMemory.Add(1)
				}
			}
			if err != nil {
				return fmt.Errorf("%s: %w", im.inv.Files[i].Key, err)
			}
			runs[i] = r
			return nil
		})
	}
	err = g.Wait()
	st.SortedInMemory = int(inMemory.Load())
	if err != nil {
		return nil, st, err
	}
	runs = sorted.NonEmpty(runs)
	sorted.SortByKey(runs)
	clusters := importer.Overlapping(runs, sorted.Span)
	var merged int
	for _, c := range clusters {
		merged += len(c)
		if len(c) > importer.MaxClusterRuns {
			return nil, st, &importer.FallbackError{Reason: fmt.Sprintf("%d runs overlap one another (at most %d are merged)", len(c), importer.MaxClusterRuns)}
		}
	}
	if importer.Widespread(merged, len(runs)) {
		return nil, st, &importer.FallbackError{Reason: fmt.Sprintf("%d of %d runs overlap", merged, len(runs))}
	}
	st.Clusters, st.MergedRuns = len(clusters), merged
	if len(clusters) > 0 {
		out, err := im.mergeClusters(ctx, runs, clusters)
		if err != nil {
			return nil, st, err
		}
		runs = out
	}
	st.Runs = len(runs)
	return runs, st, nil
}

// streamFile reads file i in order into a run of its own.
func (im *job) streamFile(ctx context.Context, i, encoders int) (*sorted.Run, error) {
	rd, err := im.openInput(ctx, i)
	if err != nil {
		return nil, err
	}
	defer rd.Close()
	return im.enc.Encode(ctx, rd, encoders)
}

// openInput opens input file i: CSV and Parquet natively, ORC through
// duckdb (written in its order to a staged Parquet file, its row count
// checked on reading back).
func (im *job) openInput(ctx context.Context, i int) (rowReader, error) {
	f := im.inv.Files[i]
	switch im.inv.Format {
	case FormatCSV:
		return openCSV(f.Path, im.inv, &im.rules)
	case FormatParquet:
		return openParquet(f.Path, parquetInventory, &im.rules, &im.inv.present)
	case FormatORC:
		return im.openORC(ctx, i)
	}
	return nil, fmt.Errorf("%s: format %s", f.Path, im.inv.Format)
}

// openORC transcodes ORC input file i through duckdb to a staged Parquet
// file and opens it.
func (im *job) openORC(ctx context.Context, i int) (rowReader, error) {
	d, err := im.duckdb(ctx)
	if err != nil {
		return nil, err
	}
	name := fmt.Sprintf("orc-%06d-%d", i, im.seq.Add(1))
	out := filepath.Join(im.scratch, name+".parquet")
	// Its own spill directory: the workers transcode at once, and duckdb
	// before 2.0 corrupts the spill files of another process in its
	// directory.
	s := im.orcSession()
	s.TempName = name
	// Every entry, none dropped in SQL: the Go side checks and filters
	// each, and counts them against the rows written.
	n, err := d.Transcode(ctx, s, sourceSQL(im.inv, []string{im.inv.Files[i].Path}, false, nil), out)
	if err != nil {
		_ = os.Remove(out)
		return nil, err
	}
	rd, err := openParquet(out, parquetStaged, &im.rules, nil)
	if err != nil {
		_ = os.Remove(out)
		return nil, err
	}
	return &stagedReader{parquetReader: rd, path: out, want: n}, nil
}

// orcSession is an ORC file's transcode: the stream path's workers read
// up to one file each at once, so each takes its share of the workers'
// threads and of duckBudget.
func (im *job) orcSession() importer.Session {
	par := max(1, min(im.workers, len(im.inv.Files)))
	return importer.Session{Threads: max(1, im.workers/par), Memory: max(importer.MinMemory, duckBudget/int64(par))}
}

// stagedReader is a staged file's reader: it checks the rows read are
// the rows duckdb wrote, and removes the file when closed.
type stagedReader struct {
	*parquetReader
	path string
	want int64
}

func (s *stagedReader) Read() ([]Row, error) {
	rows, err := s.parquetReader.Read()
	if errors.Is(err, io.EOF) && s.row != s.want {
		return nil, &dataset.InvariantError{Reason: fmt.Sprintf("duckdb wrote %d rows to %s, %d were read back", s.want, s.path, s.row)}
	}
	return rows, err
}

func (s *stagedReader) Close() error {
	err := s.parquetReader.Close()
	_ = os.Remove(s.path)
	return err
}

// sortFile reads file i whole, sorts it in memory and encodes it: one
// such sort at a time, of at most repairRows rows.
func (im *job) sortFile(ctx context.Context, i, encoders int) (*sorted.Run, error) {
	select {
	case im.memory <- struct{}{}:
	case <-ctx.Done():
		return nil, context.Cause(ctx)
	}
	defer func() { <-im.memory }()
	rd, err := im.openInput(ctx, i)
	if err != nil {
		return nil, err
	}
	var all []Row
	for {
		if ctx.Err() != nil {
			_ = rd.Close()
			return nil, context.Cause(ctx)
		}
		rows, err := rd.Read()
		if errors.Is(err, io.EOF) {
			break
		}
		if err != nil {
			_ = rd.Close()
			return nil, err
		}
		all = append(all, rows...)
		if len(all) > repairRows {
			_ = rd.Close()
			return nil, &importer.FallbackError{Reason: fmt.Sprintf("%s is not sorted and holds more than %d rows", im.inv.Files[i].Key, repairRows)}
		}
	}
	if err := rd.Close(); err != nil {
		return nil, err
	}
	slices.SortStableFunc(all, func(a, b Row) int { return compareRows(&a, &b) })
	return im.enc.Encode(ctx, &rowsReader{rows: all}, encoders)
}

// rowsReader reads rows held in memory.
type rowsReader struct{ rows []Row }

func (r *rowsReader) Read() ([]Row, error) {
	if len(r.rows) == 0 {
		return nil, io.EOF
	}
	n := min(batchRows, len(r.rows))
	out := r.rows[:n]
	r.rows = r.rows[n:]
	return out, nil
}

func (r *rowsReader) Close() error { return nil }

// mergeClusters merges each cluster's runs into one and returns every run
// in key order.
func (im *job) mergeClusters(ctx context.Context, runs []*sorted.Run, clusters [][]int) ([]*sorted.Run, error) {
	merged := make([]*sorted.Run, len(clusters))
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(im.workers)
	encoders := max(1, im.workers/len(clusters))
	for ci, c := range clusters {
		g.Go(func() error {
			in := make([]*sorted.Run, len(c))
			for j, i := range c {
				in[j] = runs[i]
			}
			r, err := im.merge(gctx, in, encoders)
			if err != nil {
				return err
			}
			merged[ci] = r
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		for _, r := range merged {
			if r != nil {
				_ = os.RemoveAll(r.Dir)
			}
		}
		return nil, err
	}
	gone := map[int]bool{}
	for _, c := range clusters {
		for _, i := range c {
			gone[i] = true
			_ = os.RemoveAll(runs[i].Dir)
		}
	}
	var out []*sorted.Run
	for i, r := range runs {
		if !gone[i] {
			out = append(out, r)
		}
	}
	out = append(out, merged...)
	sorted.SortByKey(out)
	return out, nil
}

// merge merges sorted runs into one, reading their parts back.
func (im *job) merge(ctx context.Context, in []*sorted.Run, encoders int) (*sorted.Run, error) {
	m := &mergeReader{}
	defer m.Close()
	for _, r := range in {
		pr := &partsReader{rules: &im.rules}
		for _, p := range r.Parts {
			pr.paths = append(pr.paths, p.Path)
		}
		m.in = append(m.in, &mergeInput{rd: pr, at: len(m.in)})
	}
	return im.enc.Encode(ctx, m, encoders)
}

// partsReader reads a run's parts in order, verbatim.
type partsReader struct {
	paths []string
	rules *rules
	cur   *parquetReader
}

func (p *partsReader) Read() ([]Row, error) {
	for {
		if p.cur == nil {
			if len(p.paths) == 0 {
				return nil, io.EOF
			}
			r, err := openParquet(p.paths[0], parquetPart, p.rules, nil)
			if err != nil {
				return nil, err
			}
			p.cur, p.paths = r, p.paths[1:]
		}
		rows, err := p.cur.Read()
		if errors.Is(err, io.EOF) {
			_ = p.cur.Close()
			p.cur = nil
			continue
		}
		return rows, err
	}
}

func (p *partsReader) Close() error {
	if p.cur != nil {
		return p.cur.Close()
	}
	return nil
}

// mergeReader merges sorted inputs by compareRows (ties by input).
type mergeReader struct {
	in   []*mergeInput
	h    mergeHeap
	init bool
}

type mergeInput struct {
	rd   rowReader
	rows []Row
	i    int
	at   int // the input's position, the tie-break
}

// fill makes in's next row available; false at its end.
func (in *mergeInput) fill() (bool, error) {
	for in.i >= len(in.rows) {
		rows, err := in.rd.Read()
		if errors.Is(err, io.EOF) {
			return false, nil
		}
		if err != nil {
			return false, err
		}
		in.rows, in.i = rows, 0
	}
	return true, nil
}

type mergeHeap []*mergeInput

func (h mergeHeap) Len() int { return len(h) }
func (h mergeHeap) Less(a, b int) bool {
	if c := compareRows(&h[a].rows[h[a].i], &h[b].rows[h[b].i]); c != 0 {
		return c < 0
	}
	return h[a].at < h[b].at
}
func (h mergeHeap) Swap(a, b int) { h[a], h[b] = h[b], h[a] }
func (h *mergeHeap) Push(x any)   { *h = append(*h, x.(*mergeInput)) }
func (h *mergeHeap) Pop() any {
	old := *h
	x := old[len(old)-1]
	*h = old[:len(old)-1]
	return x
}

func (m *mergeReader) Read() ([]Row, error) {
	if !m.init {
		m.init = true
		for _, in := range m.in {
			ok, err := in.fill()
			if err != nil {
				return nil, err
			}
			if ok {
				m.h = append(m.h, in)
			}
		}
		heap.Init(&m.h)
	}
	if len(m.h) == 0 {
		return nil, io.EOF
	}
	out := make([]Row, 0, batchRows)
	for len(out) < batchRows && len(m.h) > 0 {
		in := m.h[0]
		out = append(out, in.rows[in.i])
		in.i++
		ok, err := in.fill()
		if err != nil {
			return nil, err
		}
		if ok {
			heap.Fix(&m.h, 0)
		} else {
			heap.Pop(&m.h)
		}
	}
	return out, nil
}

func (m *mergeReader) Close() error {
	var errs []error
	for _, in := range m.in {
		errs = append(errs, in.rd.Close())
	}
	return errors.Join(errs...)
}

// footerOverlaps counts a Parquet inventory's files whose key range, by
// their row groups' statistics, overlaps another file's; false when a
// file's statistics do not give it. It reads footers only.
func footerOverlaps(inv *Inventory) (int, bool) {
	var runs []*sorted.Run
	for _, f := range inv.Files {
		lo, hi, ok := footerRange(f.Path)
		if !ok {
			return 0, false
		}
		runs = append(runs, &sorted.Run{Min: lo, Max: hi})
	}
	sorted.SortByKey(runs)
	n := 0
	for _, c := range importer.Overlapping(runs, sorted.Span) {
		n += len(c)
	}
	return n, true
}

// footerRange is a Parquet file's key range by its row groups' exact
// statistics (min_value and max_value).
func footerRange(path string) (lo, hi string, ok bool) {
	f, err := os.Open(path)
	if err != nil {
		return "", "", false
	}
	defer f.Close()
	st, err := f.Stat()
	if err != nil {
		return "", "", false
	}
	pf, err := parquet.OpenFile(f, st.Size(), parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true))
	if err != nil {
		return "", "", false
	}
	leaf, found := pf.Schema().Lookup("key")
	if !found {
		return "", "", false
	}
	first := true
	for _, rg := range pf.Metadata().RowGroups {
		s := rg.Columns[leaf.ColumnIndex].MetaData.Statistics
		if s.MinValue == nil || s.MaxValue == nil {
			return "", "", false
		}
		if first || string(s.MinValue) < lo {
			lo = string(s.MinValue)
		}
		if first || string(s.MaxValue) > hi {
			hi = string(s.MaxValue)
		}
		first = false
	}
	return lo, hi, !first
}
