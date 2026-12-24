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

// source is the inventory as the range path sorts it: every file at once,
// its rows checked and filtered by sourceSQL and again by the rules as the
// sorted files are read back.
func (im *job) source(ctx context.Context) (src sorted.Source[Object], err error) {
	d, err := im.duckdb(ctx)
	if err != nil {
		return src, err
	}
	paths := make([]string, len(im.inv.Files))
	for i, f := range im.inv.Files {
		paths[i] = f.Path
		if im.inv.Format != FormatParquet {
			continue
		}
		// duckdb would find one type for them all: each file's columns are
		// checked as they are.
		rd, err := openParquet(f.Path, &im.rules, &im.inv.present)
		if err != nil {
			return src, err
		}
		_ = rd.Close()
	}
	gz := false
	if im.inv.Format == FormatCSV {
		if gz, err = gzipped(paths[0]); err != nil {
			return src, err
		}
	}
	return sorted.Source[Object]{
		Duck:     d,
		Select:   sourceSQL(im.inv, paths, gz, &im.rules),
		Bytes:    im.rep.InputBytes,
		Open:     func(path string) (sorted.File[Object], error) { return openParquet(path, &im.rules, nil) },
		SeedFrom: im.opt.SeedFrom,
		Seed:     source.Locator{Kind: "s3", Root: "s3://" + im.inv.Bucket, Container: im.inv.Bucket},
		Workers:  im.opt.Workers,
		Scratch:  im.scratch,
	}, nil
}
