// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"context"
	"os"
	"path/filepath"

	"github.com/varveio/swath/internal/importer/sorted"
)

// source is the inventory as the range path sorts it: every file at once,
// its rows checked and filtered by sourceSQL and again by the rules as the
// sorted files are read back.
func (im *job) source(ctx context.Context, paths []string, r *rules) (src sorted.Source[Object], err error) {
	var gz []bool
	switch im.inv.Format {
	case FormatCSV:
		gz = make([]bool, len(paths))
		for i, p := range paths {
			if gz[i], err = gzipped(p); err != nil {
				return src, err
			}
		}
	case FormatORC:
		if err := im.checkORC(ctx, paths, r); err != nil {
			return src, err
		}
	case FormatParquet:
		src.Input = func(path string) (sorted.File[Object], error) { return openParquet(path, r, &im.inv.present) }
		for i, f := range im.inv.fieldAt {
			if f >= 0 {
				src.Columns = append(src.Columns, im.inv.Columns[i])
			}
		}
	}
	src.Select = sourceSQL(im.inv, paths, gz, r)
	src.Open = func(path string) (sorted.File[Object], error) { return openParquet(path, r, nil) }
	return src, nil
}

// checkORC refuses the ORC files at paths for their columns, before any entry
// is read, as openORC does: by a Parquet file duckdb writes of them, here of
// no entry. Files of two types of a column are read as one that holds both.
func (im *job) checkORC(ctx context.Context, paths []string, r *rules) error {
	out := filepath.Join(im.scratch, "orc-columns.parquet")
	defer os.Remove(out)
	if _, err := im.duck.Transcode(ctx, im.orcSession(), sourceSQL(im.inv, paths, nil, nil)+" LIMIT 0", out); err != nil {
		return err
	}
	rd, err := openParquet(out, r, nil)
	if err != nil {
		return err
	}
	return rd.Close()
}
