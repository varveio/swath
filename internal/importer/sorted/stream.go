// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
	"sync"
	"sync/atomic"

	"golang.org/x/sync/errgroup"
	"golang.org/x/sync/semaphore"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/schema"
)

// The stream path takes a report's files as they are, sorting none of them
// unless it must. No report promises an order, but its files are usually
// sorted each, and together either disjoint (shards of the key space) or a
// few that overlap. Files that overlap by their key statistics are merged as
// they are read; the others are read each on its own, in parallel. The order
// of every row is checked, whatever the statistics say, and what is out of
// order is repaired where it is: a file with a descent is sorted in memory,
// the files of runs that turn out to overlap (or to split a key's rows) are
// read again, merged. More than that ends the stream path
// (importer.FallbackError).

// maxMerge is the most files merged into one run, and the most open at
// once: each holds about 40 MiB of pages and rows, so all of them about what
// the range path gives duckdb.
const maxMerge = DuckBudget / (40 << 20)

// repairRows is the most rows sorted in memory at a time.
const repairRows = 5_000_000

// Input is one file to read.
type Input[P any] interface {
	Reader[P]
	io.Closer
}

// Files are the files of a kind's stream path.
type Files[P any] struct {
	Names []string // what an error calls each
	// Open opens file i; a file is read again when its rows must be put in
	// order, never twice at once.
	Open func(ctx context.Context, i int) (Input[P], error)
	// Span is a range that holds file i's keys, false when it is not known;
	// nil: no file's is.
	Span    func(i int) (lo, hi string, ok bool)
	Workers int
	Log     func(string) // nil: none
}

// StreamStats account the stream path.
type StreamStats struct {
	Files int `json:"files"`
	Runs  int `json:"runs"`
	// SortedInMemory are files whose rows descend somewhere, sorted in
	// memory; Clusters the groups of files merged for their overlapping
	// keys, holding MergedRuns files.
	SortedInMemory int `json:"sorted_in_memory"`
	Clusters       int `json:"clusters_merged"`
	MergedRuns     int `json:"runs_merged"`
	// FooterOverlaps is the files whose key statistics (Files.Span) overlap
	// another's, read before any row; -1 when they are not known.
	FooterOverlaps int `json:"footer_overlaps"`
}

// stream is a conversion by the stream path.
type stream[P any] struct {
	*Encoder[P]
	files    Files[P]
	unsorted []atomic.Bool       // by file: its rows descend somewhere
	open     *semaphore.Weighted // files, maxMerge
	memory   chan struct{}       // one group's rows sorted in memory at a time
	log      sync.Mutex
}

// byStream converts files into runs by the stream path. It leaves no run
// when it fails: the range path then sorts in the same work directory.
func (e *Encoder[P]) byStream(ctx context.Context, files Files[P]) (runs []*Run, st *StreamStats, err error) {
	n := len(files.Names)
	s := &stream[P]{Encoder: e, files: files, unsorted: make([]atomic.Bool, n), open: semaphore.NewWeighted(maxMerge), memory: make(chan struct{}, 1)}
	st = &StreamStats{Files: n, FooterOverlaps: -1}
	defer func() {
		for i := range s.unsorted {
			if s.unsorted[i].Load() {
				st.SortedInMemory++
			}
		}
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
	runs = NonEmpty(runs)
	SortByKey(runs)
	if clusters := overlapping(runs); len(clusters) > 0 {
		// Each cluster's runs give way to one of all their files.
		groups = groups[:0]
		merged := 0
		for _, c := range clusters {
			var files []int
			for _, i := range c {
				files = append(files, runs[i].files...)
			}
			if len(files) > maxMerge {
				return runs, st, &importer.FallbackError{Reason: fmt.Sprintf("%d files overlap one another (at most %d are merged)", len(files), maxMerge)}
			}
			groups = append(groups, files)
			merged += len(c)
		}
		st.Clusters, st.MergedRuns = st.Clusters+len(clusters), st.MergedRuns+merged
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
	st.Runs = len(runs)
	return runs, st, nil
}

// plan is the files in the groups they are first read in: those whose spans
// overlap together, and any other alone.
func (s *stream[P]) plan(st *StreamStats) ([][]int, error) {
	spans := make([]*Run, len(s.files.Names))
	groups := make([][]int, len(spans))
	known := s.files.Span != nil
	for i := range spans {
		spans[i], groups[i] = &Run{files: []int{i}}, []int{i}
		if known {
			spans[i].Min, spans[i].Max, known = s.files.Span(i)
		}
	}
	if !known {
		return groups, nil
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

// encode encodes each group of files into a run, at once.
func (s *stream[P]) encode(ctx context.Context, groups [][]int) ([]*Run, error) {
	runs := make([]*Run, len(groups))
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(s.files.Workers)
	encoders := max(1, s.files.Workers/len(groups))
	for i, files := range groups {
		g.Go(func() error {
			r, err := s.encodeGroup(ctx, files, encoders)
			if err != nil {
				names := s.files.Names[files[0]]
				if len(files) > 1 {
					names += fmt.Sprintf(" and %d files merged with it", len(files)-1)
				}
				return fmt.Errorf("%s: %w", names, err)
			}
			r.files, runs[i] = files, r
			return nil
		})
	}
	if err := g.Wait(); err != nil {
		remove(runs)
		return nil, err
	}
	return runs, nil
}

// encodeGroup merges files into a run. When one is found to descend, every
// file that does is, and the group read again, those sorted in memory.
func (s *stream[P]) encodeGroup(ctx context.Context, files []int, encoders int) (*Run, error) {
	n := int64(len(files))
	if err := s.open.Acquire(ctx, n); err != nil {
		return nil, context.Cause(ctx)
	}
	defer s.open.Release(n)
	r, err := s.tryGroup(ctx, files, encoders)
	if !s.descends(err) {
		return r, err
	}
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(s.files.Workers)
	for _, i := range files {
		if s.unsorted[i].Load() {
			continue
		}
		g.Go(func() error {
			rd, err := s.files.Open(gctx, i)
			if err != nil {
				return err
			}
			defer rd.Close()
			for c := (&checked[P]{Input: rd, file: i}); err == nil; {
				if _, err = c.Read(); err == nil {
					err = context.Cause(gctx)
				}
			}
			if errors.Is(err, io.EOF) || s.descends(err) {
				return nil
			}
			return err
		})
	}
	if err := g.Wait(); err != nil {
		return nil, err
	}
	return s.tryGroup(ctx, files, encoders)
}

// descends reports whether err is a file's descent, and marks the file.
func (s *stream[P]) descends(err error) bool {
	var d *descent
	if !errors.As(err, &d) {
		return false
	}
	s.unsorted[d.file].Store(true)
	if s.files.Log != nil {
		s.log.Lock()
		defer s.log.Unlock()
		s.files.Log(fmt.Sprintf("stream: %s: %v; sorting it in memory", s.files.Names[d.file], d))
	}
	return true
}

func (s *stream[P]) tryGroup(ctx context.Context, files []int, encoders int) (r *Run, err error) {
	m := &merge[P]{}
	defer func() {
		if cerr := m.Close(); err == nil && cerr != nil {
			remove([]*Run{r})
			r, err = nil, cerr
		}
	}()
	var unsorted []int
	for _, i := range files {
		if s.unsorted[i].Load() {
			unsorted = append(unsorted, i)
			continue
		}
		rd, err := s.files.Open(ctx, i)
		if err != nil {
			return nil, err
		}
		rd = &checked[P]{Input: rd, file: i}
		if len(files) > 1 {
			rd = readAhead(ctx, rd)
		}
		m.in = append(m.in, rd)
	}
	if len(unsorted) > 0 {
		select {
		case s.memory <- struct{}{}:
		case <-ctx.Done():
			return nil, context.Cause(ctx)
		}
		defer func() { <-s.memory }()
		rows, err := s.sort(ctx, unsorted)
		if err != nil {
			return nil, err
		}
		m.in = append(m.in, rows)
	}
	return s.Encode(ctx, m, encoders)
}

// sort reads files whole and sorts their rows by key in memory.
func (s *stream[P]) sort(ctx context.Context, files []int) (*rowsReader[P], error) {
	var all []schema.Row[P]
	for _, i := range files {
		rd, err := s.files.Open(ctx, i)
		if err != nil {
			return nil, err
		}
		for err == nil && len(all) <= repairRows {
			var rows []schema.Row[P]
			if rows, err = rd.Read(); err == nil {
				all = append(all, rows...)
				err = context.Cause(ctx)
			}
		}
		if errors.Is(err, io.EOF) {
			err = nil
		}
		if err = errors.Join(err, rd.Close()); err != nil {
			return nil, err
		}
		if len(all) > repairRows {
			return nil, &importer.FallbackError{Reason: fmt.Sprintf("%s is not sorted, and more than %d rows are to be sorted in memory", s.files.Names[i], repairRows)}
		}
	}
	slices.SortStableFunc(all, func(a, b schema.Row[P]) int { return strings.Compare(a.Key, b.Key) })
	return &rowsReader[P]{rows: all}, nil
}

// remove removes runs' files.
func remove(runs []*Run) {
	for _, r := range runs {
		if r != nil {
			_ = os.RemoveAll(r.Dir)
		}
	}
}
