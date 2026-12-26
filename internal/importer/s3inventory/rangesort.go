// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"context"
	"fmt"
	"os"
	"path/filepath"
	"strings"

	"github.com/varveio/swath/internal/importer"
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
		src.Input = func(path string) (sorted.File[Object], error) { return openParquet(path, r, im.inv) }
	}
	src.Select = sourceSQL(im.inv, paths, gz, r)
	src.Open = func(path string) (sorted.File[Object], error) { return openParquet(path, r, nil) }
	return src, nil
}

// checkORC refuses the ORC files at paths for their columns, before any entry
// is read, as openORC does: by the Parquet file duckdb writes of each, here of
// no entry. Read together, a column of two types would be cast to one.
func (im *job) checkORC(ctx context.Context, paths []string, r *rules) error {
	dir := filepath.Join(im.scratch, "orc-columns")
	if err := os.Mkdir(dir, 0o755); err != nil {
		return err
	}
	defer os.RemoveAll(dir)
	staged := func(i int) string { return filepath.Join(dir, fmt.Sprintf("%06d.parquet", i)) }
	var sql strings.Builder
	for i, path := range paths {
		fmt.Fprintf(&sql, "COPY (%s LIMIT 0) TO %s (FORMAT parquet);\n", sourceSQL(im.inv, []string{path}, nil, nil), importer.Quote(staged(i)))
	}
	if _, err := im.duck.Run(ctx, im.orcSession(), sql.String()); err != nil {
		return err
	}
	for i := range paths {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		rd, err := openParquet(staged(i), r, nil)
		if err == nil {
			err = rd.Close()
		}
		if err != nil {
			return fmt.Errorf("%s: %w", im.inv.Files[i].Key, err)
		}
	}
	return nil
}
