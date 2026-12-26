// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"github.com/varveio/swath/internal/importer/sorted"
)

// source is the inventory as the range path sorts it: every file at once,
// its rows checked and filtered by sourceSQL and again by the rules as the
// sorted files are read back.
func (im *job) source(paths []string, r *rules) (src sorted.Source[Object], err error) {
	var gz []bool
	switch im.inv.Format {
	case FormatCSV:
		gz = make([]bool, len(paths))
		for i, p := range paths {
			if gz[i], err = gzipped(p); err != nil {
				return src, err
			}
		}
	case FormatParquet:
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
