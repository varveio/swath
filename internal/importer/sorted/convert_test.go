// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"errors"
	"path/filepath"
	"testing"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/importertest"
)

// TestConvertRange: duckdb is found, and is in the report, before the files
// are looked at, and the ranges are of the bytes the report has.
func TestConvertRange(t *testing.T) {
	bad := errors.New("not a file of the report's")
	files := func(duckdb string) Files[from] {
		fs, err := NewFiles[from]("", nil, []importer.File{{Path: "f0", Size: 1}}, importer.Common{Workers: 2}, t.TempDir(), duckdb)
		if err != nil {
			t.Fatal(err)
		}
		fs.Bytes = 20 << 28
		return fs
	}
	refuse := func([]string) (Source[from], error) { return Source[from]{}, bad }

	var c Conversion
	if _, err := newEncoder(t).Convert(t.Context(), ModeRange, files(filepath.Join(t.TempDir(), "no-duckdb")), refuse, &c); !errors.Is(err, importer.ErrDuckDB) || c.DuckDB != nil {
		t.Errorf("without duckdb: %v, %+v", err, c.DuckDB)
	}
	bin := importertest.DuckDB(t)
	if _, err := newEncoder(t).Convert(t.Context(), ModeRange, files(bin), refuse, &c); !errors.Is(err, bad) || c.DuckDB == nil {
		t.Errorf("a file refused: %v, %+v", err, c.DuckDB)
	}
	parts, err := newEncoder(t).Convert(t.Context(), ModeRange, files(bin), func([]string) (Source[from], error) {
		return Source[from]{
			Select: "SELECT printf('k%04d', range) AS key FROM range(1000)",
			Open: func(path string) (File[from], error) {
				return OpenParquet(path, func(parquet.LeafColumn) (Setter[row], error) {
					return func(r *row, v parquet.Value, ar *Arena) error { r.Key = ar.Str(v.ByteArray()); return nil }, nil
				}, func(r *row) (*row, error) { return r, nil })
			},
		}, nil
	}, &c)
	if err != nil || len(parts) == 0 || c.Range.Ranges != 21 || c.Range.RowsRead != 1000 {
		t.Errorf("%v, %d parts, %+v", err, len(parts), c.Range)
	}
}
