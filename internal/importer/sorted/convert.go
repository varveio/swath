// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"context"
	"errors"
	"path/filepath"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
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

// Convert puts the rows of a kind's files in key order, by mode, as the
// dataset's parts.
// source, called when they are sorted by range, all of them local then, is
// the same files, at paths, as SQL; its Bytes, Workers and Scratch, and its
// Duck when it gives none, are set from files.
// c is filled in as far as the conversion got, also when it fails.
func (e *Encoder[P]) Convert(ctx context.Context, mode string, files Files[P], source func(ctx context.Context, paths []string) (Source[P], error), c *Conversion) ([]dataset.Part, error) {
	if c.ModeUsed = mode; mode == ModeAuto {
		c.ModeUsed = ModeStream
	}
	if len(files.Files) == 0 { // an empty bucket's report: an empty dataset
		return nil, nil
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
	// The SQL names the files, so all are there before it is made.
	if err := files.From.Stage(ctx); err != nil {
		return nil, err
	}
	paths := make([]string, len(files.Files))
	for i := range paths {
		paths[i] = files.Files[i].Path
	}
	src, err := source(ctx, paths)
	if err != nil {
		return nil, err
	}
	if src.Duck == nil {
		if src.Duck, err = importer.FindDuckDB(ctx, files.DuckDB); err != nil {
			return nil, err
		}
		src.Duck.Temp = filepath.Join(files.Scratch, "duckdb")
	}
	c.DuckDB = &src.Duck.DuckDBInfo
	if src.Columns != nil {
		if err := SameColumns(paths, src.Columns); err != nil {
			return nil, err
		}
	}
	src.Bytes, src.Workers, src.Scratch = importer.TotalBytes(files.Files), files.Workers, files.Scratch
	runs, st, err := e.ByRange(ctx, src)
	c.Range = st
	if err != nil {
		return nil, err
	}
	return Place(runs)
}
