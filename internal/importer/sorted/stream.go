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
	"strconv"
	"strings"
	"sync"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/objfile"
)

// The stream path takes a report's files as they are. No report promises an
// order, but its files are usually sorted each, and together either disjoint
// (shards of the key space) or a few that overlap. Files that overlap by
// their key statistics are merged as they are read; the others are read each
// on its own, in parallel. The kind's Order checks every row, whatever the
// statistics say. Files out of order are read again and sorted in memory, and
// those of runs that turn out to overlap (or to split a key's rows) are read
// again, merged. More than that ends the stream path (importer.FallbackError).

// maxMerge is the most files merged into one run, and the most open at
// once: each holds about 40 MiB of pages and rows, so all of them about what
// the range path gives duckdb.
const maxMerge = DuckBudget / (40 << 20)

// repairRows is the most rows sorted in memory at a time, and DuckBudget their
// most bytes.
const repairRows = 5_000_000

// Input is one file to read.
type Input[P any] interface {
	Reader[P]
	io.Closer
}

// Files are a report's files, and how the stream path reads them.
type Files[P any] struct {
	Files []importer.File
	Bytes int64             // theirs, as the kind's report has it
	From  *importer.Fetcher // copies them from a bucket; nil: they are local
	// Open opens file i; a file is read again when its rows must be put in
	// order, never twice at once.
	Open    func(ctx context.Context, i int) (Input[P], error)
	Footers []Footer // of each, for its keys; nil: not read
	Workers int
	Log     func(string)                                      // nil: none
	Scratch string                                            // the range path's files
	Duck    func(ctx context.Context) (*importer.Duck, error) // finds the range path's duckdb
	// SeedFrom and Seed are the range path's (Source).
	SeedFrom string
	Seed     source.Locator
}

// NewFiles are files, in the bucket at root as importer.NewFetcher has them, to
// convert as c says, with scratch for what is not the dataset's and duckdb the
// command. Their Open, and Footers, are the kind's to set.
func NewFiles[P any](root string, bucket objfile.Opener, files []importer.File, c importer.Common, scratch, duckdb string) (Files[P], error) {
	from, err := importer.NewFetcher(root, bucket, files, filepath.Join(scratch, "copies"))
	return Files[P]{Files: files, Bytes: importer.TotalBytes(files), From: from, Workers: c.Workers, Log: c.Log, Scratch: scratch,
		Duck: func(ctx context.Context) (*importer.Duck, error) {
			d, err := importer.FindDuckDB(ctx, duckdb)
			if err != nil {
				return nil, err
			}
			d.Temp = filepath.Join(scratch, "duckdb")
			return d, nil
		}}, err
}

// ReadFooters reads the footers of Parquet files, for their column key, into
// f, and returns how many rows they have.
func (f *Files[P]) ReadFooters(ctx context.Context, key string) (rows int64, err error) {
	f.Footers, err = ReadFooters(ctx, f.From, f.Files, key)
	for i := range f.Footers {
		rows += f.Footers[i].Rows
	}
	return rows, err
}

// StreamStats account the stream path.
type StreamStats struct {
	Files int `json:"files"`
	Runs  int `json:"runs"`
	// SortedInMemory are the files whose rows were sorted in memory;
	// Clusters the groups of files merged for their overlapping keys,
	// holding MergedRuns files.
	SortedInMemory int `json:"sorted_in_memory"`
	Clusters       int `json:"clusters_merged"`
	MergedRuns     int `json:"runs_merged"`
	// FooterOverlaps is the files whose key statistics (Files.Footers) overlap
	// another's, read before any row; -1 when they are not known.
	FooterOverlaps int `json:"footer_overlaps"`
}

// stream is a conversion by the stream path.
type stream[P any] struct {
	*Encoder[P]
	files  Files[P]
	open   *semaphore.Weighted // files, maxMerge
	reads  *semaphore.Weighted // at once, Workers
	memory sync.Mutex          // one group's rows sorted in memory at a time
}

// byStream converts files into runs by the stream path. It leaves no run
// when it fails: the range path then sorts in the same work directory.
func (e *Encoder[P]) byStream(ctx context.Context, files Files[P]) (runs []*Run, st *StreamStats, err error) {
	s := &stream[P]{Encoder: e, files: files, open: semaphore.NewWeighted(maxMerge), reads: semaphore.NewWeighted(int64(files.Workers))}
	st = &StreamStats{Files: len(files.Files), FooterOverlaps: -1}
	defer func() {
		if err != nil {
			remove(runs)
			runs = nil
		}
	}()
	groups, err := s.plan(st)
	if err != nil {
		return nil, st, err
	}
	if runs, err = s.encode(ctx, groups); err != nil {
		return nil, st, err
	}
	if clusters := overlapping(runs); len(clusters) > 0 {
		// Each cluster's runs give way to one of all their files.
		groups = groups[:0]
		for _, c := range clusters {
			var files []int
			for _, i := range c {
				files = append(files, runs[i].files...)
			}
			if len(files) > maxMerge {
				return runs, st, &importer.FallbackError{Reason: fmt.Sprintf("%d files overlap one another (at most %d are merged)", len(files), maxMerge)}
			}
			slices.Sort(files) // as plan's
			groups = append(groups, files)
			st.MergedRuns += len(files)
		}
		st.Clusters += len(clusters)
		for _, c := range clusters {
			for _, i := range c {
				remove(runs[i : i+1])
				runs[i] = nil
			}
		}
		runs = slices.DeleteFunc(runs, func(r *Run) bool { return r == nil })
		again, err := s.encode(ctx, groups)
		if err != nil {
			return runs, st, err
		}
		runs = append(runs, again...)
		SortByKey(runs)
	}
	for _, r := range runs {
		if r.inMemory {
			st.SortedInMemory += len(r.files)
		}
	}
	st.Runs = len(runs)
	return runs, st, nil
}

// plan is the files in the groups they are first read in: those whose spans
// overlap together, and any other alone.
func (s *stream[P]) plan(st *StreamStats) ([][]int, error) {
	groups := make([][]int, len(s.files.Files))
	for i := range groups {
		groups[i] = []int{i}
	}
	if s.files.Footers == nil {
		return groups, nil
	}
	spans := make([]*Run, len(groups))
	for i, f := range s.files.Footers {
		if !f.Known {
			return groups, nil
		}
		spans[i] = &Run{Min: f.Min, Max: f.Max, files: groups[i]}
	}
	SortByKey(spans)
	clusters := overlapping(spans)
	st.FooterOverlaps = 0
	for _, c := range clusters {
		st.FooterOverlaps += len(c)
	}
	for _, c := range clusters {
		if len(c) > maxMerge {
			return nil, &importer.FallbackError{Reason: fmt.Sprintf("the footers' key statistics show %d files overlapping one another (at most %d are merged)", len(c), maxMerge)}
		}
		var files []int
		for _, i := range c {
			files = append(files, spans[i].files...)
			groups[spans[i].files[0]] = nil
		}
		slices.Sort(files) // one key's rows are read in the files' order
		groups = append(groups, files)
	}
	st.Clusters, st.MergedRuns = len(clusters), st.FooterOverlaps
	return slices.DeleteFunc(groups, func(g []int) bool { return g == nil }), nil
}

// overlapping are the groups of runs (sorted by first key) whose key ranges
// overlap or touch, by their indexes: a run that starts at or before the
// furthest last key of the runs before it joins their group. A group of one
// is not returned. Touching runs share a key, which no two parts may.
func overlapping(runs []*Run) [][]int {
	var out [][]int
	var hi string
	for i, r := range runs {
		if i == 0 || r.Min > hi {
			out, hi = append(out, nil), r.Max
		}
		g := &out[len(out)-1]
		*g, hi = append(*g, i), max(hi, r.Max)
	}
	return slices.DeleteFunc(out, func(g []int) bool { return len(g) == 1 })
}

// encode encodes each group of files into a run, at once, and returns those
// with rows, by key.
func (s *stream[P]) encode(ctx context.Context, groups [][]int) ([]*Run, error) {
	runs := make([]*Run, len(groups))
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(s.files.Workers)
	encoders := max(1, s.files.Workers/len(groups))
	for i, files := range groups {
		g.Go(func() (err error) {
			if runs[i], err = s.encodeGroup(ctx, files, encoders); err != nil {
				return fmt.Errorf("%s: %w", s.names(files), err)
			}
			runs[i].files = files
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		remove(runs)
		return nil, err
	}
	runs = NonEmpty(runs)
	SortByKey(runs)
	return runs, nil
}

// names is what an error calls files.
func (s *stream[P]) names(files []int) string {
	name := s.files.Files[files[0]].Key
	if len(files) > 1 {
		name += fmt.Sprintf(" and %d files merged with it", len(files)-1)
	}
	return name
}

// encodeGroup merges files into a run, or, when their rows are found out of
// order, sorts them in memory. The files' copies are there until it returns.
func (s *stream[P]) encodeGroup(ctx context.Context, files []int, encoders int) (*Run, error) {
	n := int64(len(files))
	if err := s.open.Acquire(ctx, n); err != nil {
		return nil, context.Cause(ctx)
	}
	defer s.open.Release(n)
	done, err := s.files.From.Fetch(ctx, files)
	if err != nil {
		return nil, err
	}
	defer done()
	r, err := s.encodeMerged(ctx, files, encoders)
	var oe *importer.OrderError
	if !errors.As(err, &oe) || oe.Repeat {
		return r, err
	}
	s.memory.Lock()
	defer s.memory.Unlock()
	if s.files.Log != nil {
		s.files.Log(fmt.Sprintf("stream: %s: %v; sorting in memory", s.names(files), oe))
	}
	rows, err := s.sort(ctx, files)
	if err != nil {
		return nil, err
	}
	if r, err = s.Encode(ctx, rows, encoders); err == nil {
		r.inMemory = true
	}
	return r, err
}

// openFile opens file i, which counts as one of s.reads, as each of its
// reads does.
func (s *stream[P]) openFile(ctx context.Context, i int) (Input[P], error) {
	if err := s.reads.Acquire(ctx, 1); err != nil {
		return nil, context.Cause(ctx)
	}
	defer s.reads.Release(1)
	rd, err := s.files.Open(ctx, i)
	if err != nil {
		return nil, err
	}
	return &limited[P]{rd, ctx, s.reads}, nil
}

type limited[P any] struct {
	Input[P]
	ctx   context.Context
	reads *semaphore.Weighted
}

func (l *limited[P]) Read() ([]schema.Row[P], error) {
	if err := l.reads.Acquire(l.ctx, 1); err != nil {
		return nil, context.Cause(l.ctx)
	}
	defer l.reads.Release(1)
	return l.Input.Read()
}

func (s *stream[P]) encodeMerged(ctx context.Context, files []int, encoders int) (r *Run, err error) {
	m := &merge[P]{}
	defer func() {
		if cerr := m.Close(); err == nil && cerr != nil {
			remove([]*Run{r})
			r, err = nil, cerr
		}
	}()
	for _, i := range files {
		rd, err := s.openFile(ctx, i)
		if err != nil {
			return nil, err
		}
		if len(files) > 1 {
			rd = readAhead(ctx, rd)
		}
		m.in = append(m.in, rd)
	}
	return s.Encode(ctx, m, encoders)
}

// sort reads files whole and sorts their rows by key in memory, unless they are
// more than repairRows or DuckBudget.
func (s *stream[P]) sort(ctx context.Context, files []int) (*rowsReader[P], error) {
	var all []schema.Row[P]
	var bytes int64
	for _, i := range files {
		rd, err := s.openFile(ctx, i)
		if err != nil {
			return nil, err
		}
		for err == nil && len(all) <= repairRows && bytes <= DuckBudget {
			var rows []schema.Row[P]
			if rows, err = rd.Read(); err == nil {
				all = append(all, rows...)
				bytes += s.Schema.RowsBytes(rows)
				err = context.Cause(ctx)
			}
		}
		if errors.Is(err, io.EOF) {
			err = nil
		}
		if err = errors.Join(err, rd.Close()); err != nil {
			return nil, err
		}
		var limit string
		switch {
		case len(all) > repairRows:
			limit = strconv.Itoa(repairRows)
		case bytes > DuckBudget:
			limit = fmt.Sprintf("%d GiB", DuckBudget>>30)
		default:
			continue
		}
		return nil, &importer.FallbackError{Reason: fmt.Sprintf("%s: rows out of order, more than the %s sorted in memory", s.names(files), limit)}
	}
	slices.SortStableFunc(all, func(a, b schema.Row[P]) int { return strings.Compare(a.Key, b.Key) })
	return &rowsReader[P]{all}, nil
}

// remove removes runs' files (importer.Publish, those uploaded).
func remove(runs []*Run) {
	for _, r := range runs {
		if r != nil {
			_ = os.RemoveAll(r.Dir)
		}
	}
}
