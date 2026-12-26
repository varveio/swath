// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"context"
	"errors"
	"fmt"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/registry"
)

// The modes of Encoder.Convert: how rows are put in key order.
const (
	ModeAuto   = "auto"   // by stream, or by range where that cannot finish
	ModeStream = "stream" // each file as it is, disorder repaired locally
	ModeRange  = "range"  // sorted by duckdb
)

// Modes are the modes Encoder.Convert takes.
var Modes = []string{ModeAuto, ModeStream, ModeRange}

// Conversion is how rows were put in key order, for a kind's report.
type Conversion struct {
	ModeUsed string               `json:"mode_used"`
	Fallback string               `json:"fallback_reason,omitempty"`
	Stream   *StreamStats         `json:"stream,omitempty"`
	Range    *RangeStats          `json:"range,omitempty"`
	DuckDB   *importer.DuckDBInfo `json:"duckdb,omitempty"`
}

// Note is what the closing block says of c: why duckdb had to sort, if it had.
func (c *Conversion) Note() string {
	if c.Fallback == "" {
		return ""
	}
	return "sorted by duckdb: " + c.Fallback
}

// Tallies are a kind's counts of the rows its files gave, a T for each: a file
// is read again when its rows must be put in order, and all are when duckdb
// sorts them, but a row counts once.
type Tallies[T any] struct{ each []T }

// NewTallies are the zero counts of n files.
func NewTallies[T any](n int) *Tallies[T] { return &Tallies[T]{make([]T, n)} }

// File is file i's count, from zero, as Files.Open opens it.
func (t *Tallies[T]) File(i int) *T {
	clear(t.each[i : i+1])
	return &t.each[i]
}

// Sorted is the one count of the rows duckdb sorted, in place of the files'.
func (t *Tallies[T]) Sorted() *T {
	t.each = make([]T, 1)
	return &t.each[0]
}

// Each calls add with every count.
func (t *Tallies[T]) Each(add func(*T)) {
	for i := range t.each {
		add(&t.each[i])
	}
}

// Convert puts the rows of a kind's files in key order, by mode, as the
// dataset's parts.
// source, called when they are sorted by range, all of them local then and
// duckdb found, is the same files, at paths, as SQL; its Duck, Bytes, Workers
// and Scratch are set from files.
// c is filled in as far as the conversion got, also when it fails.
func (e *Encoder[P]) Convert(ctx context.Context, mode string, files Files[P], source func(paths []string) (Source[P], error), c *Conversion) ([]dataset.Part, error) {
	if c.ModeUsed = mode; mode == ModeAuto {
		c.ModeUsed = ModeStream
	}
	if len(files.Files) == 0 { // an empty bucket's report: an empty dataset
		return nil, nil
	}
	if files.SeedFrom != "" { // before every row is read
		if err := inventory.CheckDataset(files.SeedFrom, &files.Seed); err != nil {
			return nil, fmt.Errorf("--seed-from %s: %w", registry.RedactPlace(files.SeedFrom), err)
		}
	}
	if c.ModeUsed == ModeStream {
		runs, st, err := e.byStream(ctx, files)
		c.Stream = st
		var fb *importer.FallbackError
		if err == nil {
			return Place(runs)
		}
		if !errors.As(err, &fb) || mode == ModeStream {
			return nil, err
		}
		c.Fallback = fb.Reason
		c.ModeUsed = ModeRange
		if files.Log != nil {
			files.Log("stream: " + fb.Reason + "; sorting by range")
		}
	}
	// Both before the files are copied for duckdb.
	if err := importer.CheckPaths(files.Files); err != nil {
		return nil, err
	}
	duck, err := files.Duck(ctx)
	if err != nil {
		return nil, err
	}
	c.DuckDB = &duck.DuckDBInfo
	// The SQL names the files, so all are there before it is made.
	if err := files.From.Stage(ctx); err != nil {
		return nil, err
	}
	paths := make([]string, len(files.Files))
	for i := range paths {
		paths[i] = files.Files[i].Path
	}
	src, err := source(paths)
	if err != nil {
		return nil, err
	}
	if src.Input != nil {
		for _, path := range paths {
			f, err := src.Input(path)
			if err != nil {
				return nil, err
			}
			if err := f.Close(); err != nil {
				return nil, err
			}
		}
	}
	if src.Columns != nil {
		if err := SameColumns(paths, src.Columns); err != nil {
			return nil, err
		}
	}
	src.Duck, src.Bytes, src.Workers, src.Scratch = duck, files.Bytes, files.Workers, files.Scratch
	src.SeedFrom, src.Seed = files.SeedFrom, files.Seed
	runs, st, err := e.ByRange(ctx, src)
	c.Range = st
	if err != nil {
		return nil, err
	}
	return Place(runs)
}
