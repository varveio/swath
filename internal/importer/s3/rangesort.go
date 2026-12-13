// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"sort"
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
// buckets at splitters (a prior dataset's cuts, or a sample's quantiles),
// one streaming pass routes every row to its bucket's files, and the
// buckets are sorted at once, a few duckdb processes at a time, each into
// an LZ4 Parquet file the encoders read back as it lands. A bucket holds
// every row of a key, so a key's versions are never split. The direct path
// is one bucket sorted from the inventory itself: no routing pass.

// duckBudget is the memory the duckdb processes of an import are given in
// all, shared by those running at once; past it they spill to the scratch
// directory.
const duckBudget = 4 << 30

// maxBuckets bounds the buckets: the routing expression's depth and the
// files the routing pass holds open.
const maxBuckets = 256

// RangeStats account the range and direct paths.
type RangeStats struct {
	Buckets int `json:"buckets"`
	// Splitters is the bucket boundaries used, from SplitterSource:
	// "seed" (--seed-from's cuts), "sample" (a 1% sample), or "none".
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

// sortByRange converts the inventory by the range path (direct: one
// bucket, no routing pass).
func (im *job) sortByRange(ctx context.Context, direct bool) ([]*run, *RangeStats, error) {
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
	if !direct {
		n := im.buckets()
		switch {
		case n <= 1:
		case im.opt.SeedFrom != "":
			cuts, file, err := inventory.DatasetCuts(im.opt.SeedFrom, source.Locator{Kind: "s3", Root: "s3://" + im.inv.Bucket, Container: im.inv.Bucket})
			if err != nil {
				return nil, st, fmt.Errorf("--seed-from %s: %w", registry.RedactPlace(im.opt.SeedFrom), err)
			}
			splitters, st.SplitterSource, st.SeedCutsFile = importer.SeedSplitters(cuts, n), "seed", file
		default:
			if splitters, err = d.Sample(ctx, whole, src, n); err != nil {
				return nil, st, err
			}
			st.SplitterSource = "sample"
		}
	}
	st.SplitMs = time.Since(t).Milliseconds()
	st.Splitters, st.Buckets = len(splitters), len(splitters)+1

	// The buckets' sources: their spool files, or the inventory itself.
	type bucket struct {
		id    int
		src   string
		spool []string // the bucket's spool files, removed once it is sorted
	}
	var buckets []bucket
	spool := filepath.Join(im.scratch, "spool")
	if len(splitters) == 0 {
		buckets = []bucket{{src: src}}
	} else {
		t := time.Now()
		byBucket, err := d.Partition(ctx, whole, src, splitters, spool)
		if err != nil {
			return nil, st, err
		}
		st.RouteMs = time.Since(t).Milliseconds()
		for id, files := range byBucket {
			var ps []string
			for _, c := range files {
				st.RowsRouted += c.Rows
				st.SpoolBytes += c.Bytes
				ps = append(ps, c.Path)
			}
			// PARTITION_BY leaves bucket_id out of the files.
			buckets = append(buckets, bucket{id, fmt.Sprintf("SELECT * FROM read_parquet(%s, hive_partitioning=false)", importer.List(ps)), ps})
		}
		sort.Slice(buckets, func(a, b int) bool { return buckets[a].id < buckets[b].id })
	}
	defer os.RemoveAll(spool)
	if len(buckets) == 0 { // no row routed: every entry dropped (current objects), an empty dataset
		return nil, st, nil
	}

	// Sort jobs at once, each with its share of threads and memory; the
	// encoders read each sorted bucket back as it lands, while the next
	// buckets sort.
	jobs := max(1, min(len(buckets), 4, im.workers/2))
	if len(buckets) == 1 {
		jobs = 1
	}
	st.SortJobs = jobs
	each := importer.Session{Threads: max(1, im.workers/jobs), Memory: duckBudget / int64(jobs)}
	t = time.Now()
	type sorted struct {
		path string
		rows int64
	}
	ready := make(chan sorted, len(buckets))
	runs := make([]*run, 0, len(buckets))
	var sortedRows, readRows atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
	sorts, sctx := errgroup.WithContext(gctx)
	sorts.SetLimit(jobs)
	// sorts.Go waits for a free job: the buckets are handed to the sorts
	// from a goroutine of their own, so the encoders below start now.
	g.Go(func() error {
		for _, b := range buckets {
			sorts.Go(func() error {
				if err := faults.At("import-sort"); err != nil {
					return err
				}
				out := filepath.Join(im.scratch, fmt.Sprintf("sorted-%04d.parquet", b.id))
				s := each
				s.TempName = fmt.Sprintf("sort-%04d", b.id)
				n, err := d.SortTo(sctx, s, b.src, out)
				if err != nil {
					return fmt.Errorf("sort bucket %d: %w", b.id, err)
				}
				for _, f := range b.spool {
					_ = os.Remove(f)
				}
				sortedRows.Add(n)
				ready <- sorted{out, n}
				return nil
			})
		}
		err := sorts.Wait()
		close(ready)
		return err
	})
	results := make(chan *run, len(buckets))
	encoders := max(1, im.workers/len(buckets))
	for range max(1, min(im.workers, len(buckets))) {
		g.Go(func() error {
			for s := range ready {
				r, n, err := im.encodeSorted(gctx, s.path, encoders)
				_ = os.Remove(s.path)
				if err != nil {
					return err
				}
				if n != s.rows {
					_ = os.RemoveAll(r.dir)
					return &dataset.InvariantError{Reason: fmt.Sprintf("duckdb sorted %d rows into %s, %d were read back", s.rows, filepath.Base(s.path), n)}
				}
				if err := faults.At("import-encoded"); err != nil {
					_ = os.RemoveAll(r.dir)
					return err
				}
				readRows.Add(n)
				results <- r
			}
			return nil
		})
	}
	err = g.Wait()
	close(results)
	for r := range results {
		runs = append(runs, r)
	}
	if err != nil {
		for _, r := range runs {
			_ = os.RemoveAll(r.dir)
		}
		return nil, st, err
	}
	st.SortMs = time.Since(t).Milliseconds()
	st.RowsSorted, st.RowsRead = sortedRows.Load(), readRows.Load()
	if (len(splitters) > 0 && st.RowsRouted != st.RowsSorted) || st.RowsSorted != st.RowsRead {
		for _, r := range runs {
			_ = os.RemoveAll(r.dir)
		}
		return nil, st, &dataset.InvariantError{Reason: fmt.Sprintf("rows routed %d, sorted %d, read back %d", st.RowsRouted, st.RowsSorted, st.RowsRead)}
	}
	runs = nonEmpty(runs)
	sortRuns(runs)
	return runs, st, nil
}

// encodeSorted encodes a sorted bucket into a run; n is the rows read
// (before the rules drop any).
func (im *job) encodeSorted(ctx context.Context, path string, encoders int) (*run, int64, error) {
	rd, err := openParquet(path, parquetStaged, &im.rules)
	if err != nil {
		return nil, 0, err
	}
	defer rd.Close()
	k, err := newSink(ctx, im.runDir(), im.schema, im.partSize, encoders)
	if err != nil {
		return nil, 0, err
	}
	if err := drain(ctx, rd, k); err != nil {
		k.abort()
		var oe *importer.OrderError
		if errors.As(err, &oe) && !oe.Repeat {
			// duckdb sorted by encode(key): a descent here is a sort that
			// did not hold, never repaired. A key repeated is the input's.
			return nil, 0, &dataset.InvariantError{Reason: "a sorted bucket is out of order: " + err.Error()}
		}
		return nil, 0, err
	}
	r, err := k.close()
	return r, rd.row, err
}

// nonEmpty drops runs with no parts (a bucket whose rows the rules all
// dropped), removing their directories.
func nonEmpty(runs []*run) []*run {
	out := runs[:0]
	for _, r := range runs {
		if len(r.parts) == 0 {
			_ = os.RemoveAll(r.dir)
			continue
		}
		out = append(out, r)
	}
	return out
}

// buckets is --buckets, or by the inventory's size: one per 256 MiB of
// input, at least 16, at most maxBuckets.
func (im *job) buckets() int {
	if n := im.opt.Buckets; n > 0 {
		return min(n, maxBuckets)
	}
	return min(maxBuckets, max(16, int(im.inv.Bytes()>>28)+1))
}

// duckdb finds the duckdb command line once, safe for concurrent callers
// (e.g. parallel ORC workers in stream mode).
func (im *job) duckdb(ctx context.Context) (*importer.Duck, error) {
	im.duckMu.Lock()
	defer im.duckMu.Unlock()
	if im.duck != nil {
		return im.duck, nil
	}
	d, err := importer.FindDuckDB(ctx, im.opt.DuckDB)
	if err != nil {
		return nil, err
	}
	d.Temp = filepath.Join(im.scratch, "duckdb")
	if im.inv.Format == FormatORC {
		if err := d.CheckORC(ctx); err != nil {
			return nil, err
		}
	}
	im.duck = d
	im.rep.DuckDB = &importer.DuckDBInfo{Path: d.Path, Version: d.Version}
	return d, nil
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
		return openParquet(f.Path, parquetInventory, &im.rules)
	}
	d, err := im.duckdb(ctx)
	if err != nil {
		return nil, err
	}
	out := filepath.Join(im.scratch, fmt.Sprintf("orc-%06d-%d.parquet", i, im.seq.Add(1)))
	// Every entry, none dropped in SQL: the Go side checks and filters
	// each, and counts them against the rows written.
	n, err := d.Transcode(ctx, im.orcSession(), sourceSQL(im.inv, []string{f.Path}, false, nil), out)
	if err != nil {
		_ = os.Remove(out)
		return nil, err
	}
	rd, err := openParquet(out, parquetStaged, &im.rules)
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
