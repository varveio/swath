// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"slices"
	"sync/atomic"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source"
)

// The range path sorts with the duckdb command line. The keys are cut into
// key ranges at splitters (a prior dataset's cuts, or a sample's
// quantiles), one streaming pass routes every row to its range's files,
// and the ranges are sorted at once, a few duckdb processes at a time,
// each into an LZ4 Parquet file the encoders read back as it lands. A range
// holds every row of a key, so a key's versions are never split. With no
// splitter (no row sampled, or a seed with no rows) the source itself is
// the one range: no routing pass. (importer.Duck.Partition names a range's
// files by bucket_id.)

// DuckBudget is the memory the range sorts running at once share; past its
// share a duckdb process spills to the scratch directory. It bounds the rows
// the stream path sorts in memory too.
const DuckBudget = 4 << 30

// MaxRanges bounds the key ranges: the routing expression's depth and the
// files the routing pass holds open.
const MaxRanges = 256

// The sources of a range path's splitters (RangeStats.SplitterSource).
const (
	SplitterSeed   = "seed"   // --seed-from's cuts
	SplitterSample = "sample" // quantiles of a sample of the keys
	SplitterNone   = "none"   // the import failed before they were chosen
)

// RangeStats account the range path.
type RangeStats struct {
	Ranges int `json:"ranges"`
	// Splitters is the range boundaries used, from SplitterSource:
	// SplitterSeed, SplitterSample or SplitterNone.
	Splitters      int    `json:"splitters"`
	SplitterSource string `json:"splitter_source"`
	SeedCutsFile   string `json:"seed_cuts_file,omitempty"` // read, absent or refused
	// RowsRouted is the rows the routing pass wrote, SpoolBytes their
	// files' bytes; RowsSorted the rows the sorts wrote, RowsRead the rows
	// the encoders read back. All three agree, or the import fails.
	RowsRouted int64 `json:"rows_routed"`
	SpoolBytes int64 `json:"spool_bytes"`
	RowsSorted int64 `json:"rows_sorted"`
	RowsRead   int64 `json:"rows_read"`
	SortJobs   int   `json:"sort_jobs"` // duckdb sorts at once
	SplitMs    int64 `json:"split_ms"`
	RouteMs    int64 `json:"route_ms"`
	SortMs     int64 `json:"sort_encode_ms"`
}

// File is a Reader of a file duckdb sorted: Rows is the rows it has
// read, those it did not keep included.
type File[P any] interface {
	Reader[P]
	io.Closer
	Rows() int64
}

// Source is what a kind's range path sorts.
type Source[P any] struct {
	Duck *importer.Duck
	// Select is the SELECT of the source's rows, their key in a column
	// named key; every phase that reads the source runs it again, so it
	// must read the same rows each time.
	Select string
	// Input opens one of the Parquet files Select reads as Files.Open does.
	// Encoder.Convert opens each before any of its rows is read, so that both
	// paths refuse the same columns: Open sees only the rows Select keeps, and
	// no file where it keeps none. nil: Select reads no Parquet file, or the
	// kind has checked their columns.
	Input func(path string) (File[P], error)
	// Columns are those Select reads of Parquet files, which Encoder.Convert
	// checks are of one type in all of them (SameColumns); nil: none are.
	Columns []string
	// Within are the SQL ORDER BY terms a key's rows are sorted by, after
	// its bytes; none leaves their order to duckdb.
	Within []string
	// Unique, if set, is an SQL expression no two of a key's rows may have
	// one value of: a repeat is importer.ErrMalformed. duckdb checks it as
	// it sorts a range, spilling, so a key's rows are never held.
	Unique string
	// Bytes is the source's size, about: the key ranges are counted from
	// it. 0 is not known.
	Bytes int64
	// Open opens a file of Select's rows, sorted.
	Open func(path string) (File[P], error)
	// SeedFrom, if set, is a prior dataset of Seed whose cuts are the
	// splitters, in place of a sample.
	SeedFrom string
	Seed     source.Locator
	Workers  int
	Scratch  string // spooled and sorted files
}

// ByRange sorts src into runs by the range path.
func (e *Encoder[P]) ByRange(ctx context.Context, src Source[P]) ([]*Run, *RangeStats, error) {
	st := &RangeStats{SplitterSource: SplitterNone}
	d := src.Duck
	whole := importer.Session{Threads: src.Workers, Memory: DuckBudget, TempName: "route"}

	var splitters []string
	t := time.Now()
	n := rangeCount(src.Bytes)
	if src.SeedFrom != "" {
		cuts, file, err := inventory.DatasetCuts(src.SeedFrom, src.Seed)
		if err != nil {
			return nil, st, fmt.Errorf("--seed-from %s: %w", registry.RedactPlace(src.SeedFrom), err)
		}
		splitters, st.SplitterSource, st.SeedCutsFile = importer.SeedSplitters(cuts, n), SplitterSeed, file
	} else {
		var err error
		if splitters, err = d.Sample(ctx, whole, src.Select, n); err != nil {
			return nil, st, err
		}
		st.SplitterSource = SplitterSample
	}
	st.SplitMs = time.Since(t).Milliseconds()
	st.Splitters, st.Ranges = len(splitters), len(splitters)+1

	// The ranges' rows: their spool files', or the source's own.
	var ranges []keyRange
	spool := filepath.Join(src.Scratch, "spool")
	if len(splitters) == 0 {
		ranges = []keyRange{{rows: src.Select}}
	} else {
		t := time.Now()
		byRange, err := d.Partition(ctx, whole, src.Select, splitters, spool)
		if err != nil {
			return nil, st, err
		}
		st.RouteMs = time.Since(t).Milliseconds()
		for id, files := range byRange {
			if len(files) == 0 {
				continue
			}
			var ps []string
			for _, c := range files {
				st.RowsRouted += c.Rows
				st.SpoolBytes += c.Bytes
				ps = append(ps, c.Path)
			}
			// PARTITION_BY leaves bucket_id out of the files.
			ranges = append(ranges, keyRange{id, "SELECT * FROM " + importer.ReadParquet(ps), ps})
		}
	}
	defer os.RemoveAll(spool)
	if len(ranges) == 0 { // no row routed: every entry dropped, an empty dataset
		return nil, st, nil
	}

	// Sort jobs at once, each with its share of threads and memory, the
	// ranges in order; each sorted range is encoded as it lands, while
	// the next ranges sort. On a failure the runs encoded are left to
	// importer.Publish, which removes the work directory.
	jobs := max(1, min(len(ranges), 4, src.Workers/2))
	st.SortJobs = jobs
	each := importer.Session{Threads: max(1, src.Workers/jobs), Memory: DuckBudget / int64(jobs)}
	encoders := max(1, src.Workers/len(ranges))
	sorting := make(chan struct{}, jobs)
	encoding := make(chan struct{}, max(1, min(src.Workers, len(ranges))))
	t = time.Now()
	runs := make([]*Run, len(ranges))
	var sortedRows, readRows atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
start:
	for i, b := range ranges {
		select {
		case sorting <- struct{}{}:
		case <-gctx.Done():
			break start
		}
		g.Go(func() error {
			out, n, err := sortRange(gctx, &src, each, b)
			<-sorting
			if err != nil {
				return err
			}
			sortedRows.Add(n)
			select {
			case encoding <- struct{}{}:
			case <-gctx.Done():
				_ = os.Remove(out)
				return context.Cause(gctx)
			}
			defer func() { <-encoding }()
			r, read, err := e.encodeSorted(gctx, &src, out, encoders)
			_ = os.Remove(out)
			switch {
			case err != nil:
				return err
			case read != n:
				return &dataset.InvariantError{Reason: fmt.Sprintf("duckdb sorted %d rows into %s, %d were read back", n, filepath.Base(out), read)}
			}
			if err := faults.At("import-encoded"); err != nil {
				return err
			}
			readRows.Add(read)
			runs[i] = r
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		return nil, st, err
	}
	if slices.Contains(runs, nil) { // ctx ended before every range started
		return nil, st, context.Cause(ctx)
	}
	st.SortMs = time.Since(t).Milliseconds()
	st.RowsSorted, st.RowsRead = sortedRows.Load(), readRows.Load()
	if (len(splitters) > 0 && st.RowsRouted != st.RowsSorted) || st.RowsSorted != st.RowsRead {
		return nil, st, &dataset.InvariantError{Reason: fmt.Sprintf("rows routed %d, sorted %d, read back %d", st.RowsRouted, st.RowsSorted, st.RowsRead)}
	}
	runs = NonEmpty(runs)
	SortByKey(runs)
	return runs, st, nil
}

// keyRange is a key range of the range path: its rows (a SELECT) and the
// spool files they are in (none when they are read from the source).
type keyRange struct {
	id    int
	rows  string
	spool []string
}

// sortRange sorts b's rows into a file of the scratch directory, removes
// b's spool files, and returns the file and the rows written.
func sortRange[P any](ctx context.Context, src *Source[P], s importer.Session, b keyRange) (string, int64, error) {
	if err := faults.At("import-sort"); err != nil {
		return "", 0, err
	}
	out := filepath.Join(src.Scratch, fmt.Sprintf("sorted-%04d.parquet", b.id))
	s.TempName = fmt.Sprintf("sort-%04d", b.id)
	s.Local = len(b.spool) > 0
	rows := b.rows
	if src.Unique != "" {
		rows = fmt.Sprintf("SELECT * FROM (%s) QUALIFY CASE WHEN count(*) OVER (PARTITION BY key, %s) > 1 THEN %s ELSE true END",
			rows, src.Unique, importer.Refuse("'key ' || left(key, 64) || ': ' || "+src.Unique+" || ' is listed twice'"))
	}
	n, err := src.Duck.SortTo(ctx, s, rows, out, src.Within...)
	if err != nil {
		return "", 0, fmt.Errorf("sort range %d: %w", b.id, err)
	}
	for _, f := range b.spool {
		_ = os.Remove(f)
	}
	return out, n, nil
}

// encodeSorted encodes a sorted range into a run; n is the rows read
// (those it did not keep included).
func (e *Encoder[P]) encodeSorted(ctx context.Context, src *Source[P], path string, encoders int) (*Run, int64, error) {
	rd, err := src.Open(path)
	if err != nil {
		return nil, 0, err
	}
	defer rd.Close()
	r, err := e.Encode(ctx, rd, encoders)
	var oe *importer.OrderError
	if errors.As(err, &oe) && !oe.Repeat {
		// duckdb sorted by encode(key): a descent here is a sort that did
		// not hold, never repaired. A key repeated is the input's.
		return nil, 0, &dataset.InvariantError{Reason: "a sorted range is out of order: " + err.Error()}
	}
	return r, rd.Rows(), err
}

// rangeCount is the key ranges to aim for, of a source of about bytes: one per
// 256 MiB of input, at least 16, at most MaxRanges.
func rangeCount(bytes int64) int {
	return min(MaxRanges, max(16, int(bytes>>28)+1))
}
