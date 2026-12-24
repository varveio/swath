// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"context"

	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/source"
)

// source is the inventory as the range path sorts it: every file at once,
// its rows checked and filtered by sourceSQL and again by the rules as the
// sorted files are read back.
func (im *job) source(ctx context.Context, paths []string) (src sorted.Source[Object], err error) {
	gz := false
	switch im.inv.Format {
	case FormatCSV:
		gz, err = gzipped(paths[0])
	case FormatParquet:
		for i, f := range im.inv.fieldAt {
			if f >= 0 {
				src.Columns = append(src.Columns, im.inv.Columns[i])
			}
		}
	case FormatORC:
		src.Duck, err = im.duckdb(ctx)
	}
	src.Select = sourceSQL(im.inv, paths, gz, &im.rules)
	src.Open = func(path string) (sorted.File[Object], error) { return openParquet(path, &im.rules, nil) }
	src.SeedFrom = im.opt.SeedFrom
	src.Seed = source.Locator{Kind: "s3", Root: "s3://" + im.inv.Bucket, Container: im.inv.Bucket}
	return src, err
}
