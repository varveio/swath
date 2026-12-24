// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"context"

	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/source"
)

// The range path's bounds (sorted), which the ORC transcodes share.
const (
	duckBudget = sorted.DuckBudget
	maxRanges  = sorted.MaxRanges
)

// sortByRange converts the inventory by the range path: every file at
// once, its rows checked and filtered by sourceSQL and again by the rules
// as the sorted files are read back.
func (im *job) sortByRange(ctx context.Context) ([]*sorted.Run, *sorted.RangeStats, error) {
	none := &sorted.RangeStats{SplitterSource: sorted.SplitterNone}
	d, err := im.duckdb(ctx)
	if err != nil {
		return nil, none, err
	}
	paths := make([]string, len(im.inv.Files))
	for i, f := range im.inv.Files {
		paths[i] = f.Path
	}
	gz := false
	if im.inv.Format == FormatCSV {
		if gz, err = gzipped(paths[0]); err != nil {
			return nil, none, err
		}
	}
	return im.enc.ByRange(ctx, sorted.Source[Object]{
		Duck:     d,
		Select:   sourceSQL(im.inv, paths, gz, &im.rules),
		Bytes:    im.rep.InputBytes,
		Open:     im.openSorted,
		SeedFrom: im.opt.SeedFrom,
		Seed:     source.Locator{Kind: "s3", Root: "s3://" + im.inv.Bucket, Container: im.inv.Bucket},
		Workers:  im.workers,
		Scratch:  im.scratch,
	})
}

// openSorted opens a sorted range's file.
func (im *job) openSorted(path string) (sorted.File[Object], error) {
	r, err := openParquet(path, parquetStaged, &im.rules, nil)
	if err != nil {
		return nil, err
	}
	return r, nil
}
