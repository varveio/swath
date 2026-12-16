// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"cmp"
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
	type keyRange struct {
		id    int
		src   string
		spool []string // the range's spool files, removed once it is sorted
	}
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
			var ps []string
			for _, c := range files {
				st.RowsRouted += c.Rows
				st.SpoolBytes += c.Bytes
				ps = append(ps, c.Path)
			}
			// PARTITION_BY leaves bucket_id out of the files.
			ranges = append(ranges, keyRange{id, fmt.Sprintf("SELECT * FROM read_parquet(%s, hive_partitioning=false)", importer.List(ps)), ps})
		}
		slices.SortFunc(ranges, func(a, b keyRange) int { return cmp.Compare(a.id, b.id) })
	}
	defer os.RemoveAll(spool)
	if len(ranges) == 0 { // no row routed: every entry dropped (current objects), an empty dataset
		return nil, st, nil
	}

	// Sort jobs at once, each with its share of threads and memory; the
	// encoders read each sorted range back as it lands, while the next
	// ranges sort.
	jobs := max(1, min(len(ranges), 4, im.workers/2))
	st.SortJobs = jobs
	each := importer.Session{Threads: max(1, im.workers/jobs), Memory: duckBudget / int64(jobs)}
	t = time.Now()
	type sorted struct {
		path string
		rows int64
	}
	ready := make(chan sorted, len(ranges))
	runs := make([]*run, 0, len(ranges))
	var sortedRows, readRows atomic.Int64
	g, gctx := errgroup.WithContext(ctx)
	sorts, sctx := errgroup.WithContext(gctx)
	sorts.SetLimit(jobs)
	// sorts.Go waits for a free job: the ranges are handed to the sorts
	// from a goroutine of their own, so the encoders below start now.
	g.Go(func() error {
		for _, b := range ranges {
			sorts.Go(func() error {
				if err := faults.At("import-sort"); err != nil {
					return err
				}
				out := filepath.Join(im.scratch, fmt.Sprintf("sorted-%04d.parquet", b.id))
				s := each
				s.TempName = fmt.Sprintf("sort-%04d", b.id)
				n, err := d.SortTo(sctx, s, b.src, out)
				if err != nil {
					return fmt.Errorf("sort range %d: %w", b.id, err)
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
	results := make(chan *run, len(ranges))
	encoders := max(1, im.workers/len(ranges))
	for range max(1, min(im.workers, len(ranges))) {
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

// encodeSorted encodes a sorted range into a run; n is the rows read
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
			return nil, 0, &dataset.InvariantError{Reason: "a sorted range is out of order: " + err.Error()}
		}
		return nil, 0, err
	}
	r, err := k.close()
	return r, rd.row, err
}

// nonEmpty drops runs with no parts (a range whose rows the rules all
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

// rangeCount is the key ranges, by the inventory's size: one per 256 MiB
// of input, at least 16, at most maxRanges.
func (im *job) rangeCount() int {
	return min(maxRanges, max(16, int(im.inv.Bytes()>>28)+1))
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
		rd, err := openParquet(f.Path, parquetInventory, &im.rules)
		if err != nil {
			return nil, err
		}
		// The manifest's schema names the columns read, as it names the
		// SQL path's: one the file has and it lacks is not read, and one
		// it has and the file lacks is refused, not read as nulls.
		for c, fi := range rd.field {
			if fi >= 0 && !im.inv.present[fi] {
				rd.field[c], rd.seen[fi] = -1, false
			}
		}
		for fi, declared := range im.inv.present {
			if declared && !rd.seen[fi] {
				_ = rd.Close()
				return nil, fmt.Errorf("%s: no %s column, which the manifest's schema has", f.Path, fields[fi].name)
			}
		}
		return rd, nil
	}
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
	n, err := d.Transcode(ctx, s, sourceSQL(im.inv, []string{f.Path}, false, nil), out)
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
