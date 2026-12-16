// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"context"
	"errors"
	"fmt"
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
// splitter (no row sampled, or a seed with no rows) the inventory itself is
// the one range: no routing pass. (importer.Duck.Partition names a range's
// files by bucket_id.)

// duckBudget is the memory the duckdb processes of an import are given in
// all, shared by those running at once; past it they spill to the scratch
// directory.
const duckBudget = 4 << 30

// maxRanges bounds the key ranges: the routing expression's depth and the
// files the routing pass holds open.
const maxRanges = 256

// RangeStats account the range path.
type RangeStats struct {
	Ranges int `json:"ranges"`
	// Splitters is the range boundaries used, from SplitterSource:
	// "seed" (--seed-from's cuts), "sample" (a 1% sample), or "none" (the
	// import failed before they were chosen).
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

// sortByRange converts the inventory by the range path.
func (im *job) sortByRange(ctx context.Context) ([]*run, *RangeStats, error) {
	st := &RangeStats{SplitterSource: "none"}
	d, err := im.duckdb(ctx)
	if err != nil {
		return nil, st, err
	}
	paths := make([]string, len(im.inv.Files))
	for i, f := range im.inv.Files {
		paths[i] = f.Path
	}
	gz := false
	if im.inv.Format == FormatCSV {
		if gz, err = gzipped(paths[0]); err != nil {
			return nil, st, err
		}
	}
	src := sourceSQL(im.inv, paths, gz, &im.rules)
	whole := importer.Session{Threads: im.workers, Memory: duckBudget, TempName: "route"}

	var splitters []string
	t := time.Now()
	n := im.rangeCount()
	if im.opt.SeedFrom != "" {
		cuts, file, err := inventory.DatasetCuts(im.opt.SeedFrom, source.Locator{Kind: "s3", Root: "s3://" + im.inv.Bucket, Container: im.inv.Bucket})
		if err != nil {
			return nil, st, fmt.Errorf("--seed-from %s: %w", registry.RedactPlace(im.opt.SeedFrom), err)
		}
		splitters, st.SplitterSource, st.SeedCutsFile = importer.SeedSplitters(cuts, n), "seed", file
	} else {
		if splitters, err = d.Sample(ctx, whole, src, n); err != nil {
			return nil, st, err
		}
		st.SplitterSource = "sample"
	}
	st.SplitMs = time.Since(t).Milliseconds()
	st.Splitters, st.Ranges = len(splitters), len(splitters)+1

	// The ranges' sources: their spool files, or the inventory itself.
	var ranges []keyRange
	spool := filepath.Join(im.scratch, "spool")
	if len(splitters) == 0 {
		ranges = []keyRange{{src: src}}
	} else {
		t := time.Now()
		byRange, err := d.Partition(ctx, whole, src, splitters, spool)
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
			ranges = append(ranges, keyRange{id, fmt.Sprintf("SELECT * FROM read_parquet(%s, hive_partitioning=false)", importer.List(ps)), ps})
		}
	}
	defer os.RemoveAll(spool)
	if len(ranges) == 0 { // no row routed: every entry dropped (current objects), an empty dataset
		return nil, st, nil
	}

	// Sort jobs at once, each with its share of threads and memory, the
	// ranges in order; each sorted range is encoded as it lands, while
	// the next ranges sort. On a failure the runs encoded are left to
	// importer.Publish, which removes the work directory.
	jobs := max(1, min(len(ranges), 4, im.workers/2))
	st.SortJobs = jobs
	each := importer.Session{Threads: max(1, im.workers/jobs), Memory: duckBudget / int64(jobs)}
	encoders := max(1, im.workers/len(ranges))
	sorting := make(chan struct{}, jobs)
	encoding := make(chan struct{}, max(1, min(im.workers, len(ranges))))
	t = time.Now()
	runs := make([]*run, len(ranges))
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
			out, n, err := im.sortRange(gctx, d, each, b)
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
			r, read, err := im.encodeSorted(gctx, out, encoders)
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
	runs = nonEmpty(runs)
	sortRuns(runs)
	return runs, st, nil
}

// keyRange is a key range of the range path: its rows (src, a SELECT) and
// the spool files they are in (none when src is the inventory).
type keyRange struct {
	id    int
	src   string
	spool []string
}

// sortRange sorts b's rows into a file of the scratch directory, removes
// b's spool files, and returns the file and the rows written.
func (im *job) sortRange(ctx context.Context, d *importer.Duck, s importer.Session, b keyRange) (string, int64, error) {
	if err := faults.At("import-sort"); err != nil {
		return "", 0, err
	}
	out := filepath.Join(im.scratch, fmt.Sprintf("sorted-%04d.parquet", b.id))
	s.TempName = fmt.Sprintf("sort-%04d", b.id)
	n, err := d.SortTo(ctx, s, b.src, out)
	if err != nil {
		return "", 0, fmt.Errorf("sort range %d: %w", b.id, err)
	}
	for _, f := range b.spool {
		_ = os.Remove(f)
	}
	return out, n, nil
}

// encodeSorted encodes a sorted range into a run; n is the rows read
// (before the rules drop any).
func (im *job) encodeSorted(ctx context.Context, path string, encoders int) (*run, int64, error) {
	rd, err := openParquet(path, parquetStaged, &im.rules, nil)
	if err != nil {
		return nil, 0, err
	}
	defer rd.Close()
	r, err := im.encode(ctx, rd, encoders)
	var oe *importer.OrderError
	if errors.As(err, &oe) && !oe.Repeat {
		// duckdb sorted by encode(key): a descent here is a sort that did
		// not hold, never repaired. A key repeated is the input's.
		return nil, 0, &dataset.InvariantError{Reason: "a sorted range is out of order: " + err.Error()}
	}
	return r, rd.row, err
}

// rangeCount is the key ranges, by the inventory's size: one per 256 MiB
// of input, at least 16, at most maxRanges.
func (im *job) rangeCount() int {
	return min(maxRanges, max(16, int(im.inv.Bytes()>>28)+1))
}
