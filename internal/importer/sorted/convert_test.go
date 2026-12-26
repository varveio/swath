// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/objfile"
)

// opens is a bucket that counts the files opened, and has none.
type opens struct {
	objfile.Opener
	n atomic.Int64
}

func (o *opens) Open(context.Context, string) (objfile.Object, error) {
	o.n.Add(1)
	return nil, fs.ErrNotExist
}

// TestConvertNoDuckDB: without duckdb nothing of a report in a bucket is
// copied for it.
func TestConvertNoDuckDB(t *testing.T) {
	var b opens
	files, err := NewFiles[from]("s3://b", &b, []importer.File{{Key: "f0", Size: 1}}, importer.Common{Workers: 2}, t.TempDir(), filepath.Join(t.TempDir(), "no-duckdb"))
	if err != nil {
		t.Fatal(err)
	}
	var c Conversion
	_, err = newEncoder(t).Convert(t.Context(), ModeRange, files, nil, &c)
	if n := b.n.Load(); !errors.Is(err, importer.ErrDuckDB) || n != 0 {
		t.Errorf("%v, %d files opened", err, n)
	}
}

// TestConvertRange: duckdb is found, and is in the report, before the files
// are looked at, and the ranges are of the bytes the report has. Rows lost or
// out of order on the way through duckdb are an invariant failure.
func TestConvertRange(t *testing.T) {
	bad := errors.New("not a file of the report's")
	var scratch string
	files := func(duckdb string) Files[from] {
		scratch = t.TempDir()
		fs, err := NewFiles[from]("", nil, []importer.File{{Path: "f0", Size: 1}}, importer.Common{Workers: 2}, scratch, duckdb)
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
	open := func(path string) (File[from], error) {
		return OpenParquet(path, func(parquet.LeafColumn) (Setter[row], error) {
			return func(r *row, v parquet.Value, ar *Arena) error { r.Key = ar.Str(v.ByteArray()); return nil }, nil
		}, func(r *row) (*row, error) { return r, nil })
	}
	convert := func(open func(string) (File[from], error)) ([]dataset.Part, error) {
		c = Conversion{}
		return newEncoder(t).Convert(t.Context(), ModeRange, files(bin), func([]string) (Source[from], error) {
			return Source[from]{Select: "SELECT printf('k%04d', range) AS key FROM range(1000)", Open: open}, nil
		}, &c)
	}
	parts, err := convert(open)
	if err != nil || len(parts) == 0 || c.Range.Ranges != 21 || c.Range.RowsRead != 1000 {
		t.Errorf("%v, %d parts, %+v", err, len(parts), c.Range)
	}

	// What duckdb routed, sorted and gave back is one set of rows, in order.
	altered := func(rows func([]row) []row) func(string) (File[from], error) {
		return func(path string) (File[from], error) {
			f, err := open(path)
			return &alteredFile{File: f, rows: rows}, err
		}
	}
	refused := func(name, want string, open func(string) (File[from], error)) {
		t.Helper()
		parts, err := convert(open)
		var ie *dataset.InvariantError
		if !errors.As(err, &ie) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, %d parts, want an InvariantError saying %q", name, err, len(parts), want)
		}
	}
	refused("a sorted row not read back", "were read back", altered(func(rows []row) []row { return rows[1:] }))
	refused("a sorted range that descends", "a sorted range is out of order", altered(func(rows []row) []row { slices.Reverse(rows); return rows }))
	sorts := 0 // one at a time, with two workers
	defer faults.Set(func(point string) error {
		if point != "import-sort" {
			return nil
		}
		if sorts++; sorts > 1 {
			return nil
		}
		// The last range's rows are lost while the first is sorted.
		spool, err := filepath.Glob(filepath.Join(scratch, "spool", "*", "*"))
		if err != nil || len(spool) < 2 {
			return fmt.Errorf("spooled %q, %v", spool, err)
		}
		return parquet.WriteFile(spool[len(spool)-1], []struct {
			Key string `parquet:"key"`
		}{})
	})()
	refused("a routed row not sorted", "rows routed 1000, sorted", open)
}

// TestConvertStopped: once the import is stopped, no more of its files are
// opened for their columns.
func TestConvertStopped(t *testing.T) {
	bin := importertest.DuckDB(t)
	path := filepath.Join(t.TempDir(), "f.parquet")
	if err := parquet.WriteFile(path, []struct {
		Key string `parquet:"key"`
	}{{"a"}}); err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithCancelCause(t.Context())
	stopped := errors.New("stopped")
	files, err := NewFiles[from]("", nil, []importer.File{{Path: path}, {Path: path}}, importer.Common{Workers: 2}, t.TempDir(), bin)
	if err != nil {
		t.Fatal(err)
	}
	opened := 0
	_, err = newEncoder(t).Convert(ctx, ModeRange, files, func([]string) (Source[from], error) {
		return Source[from]{Input: func(path string) (File[from], error) {
			opened++
			cancel(stopped)
			return OpenParquet(path, func(parquet.LeafColumn) (Setter[row], error) { return nil, nil }, func(r *row) (*row, error) { return r, nil })
		}}, nil
	}, &Conversion{})
	if !errors.Is(err, stopped) || opened != 1 {
		t.Errorf("%v, %d files opened, want 1", err, opened)
	}
}

// alteredFile gives a file's rows as rows alters them, and counts those.
type alteredFile struct {
	File[from]
	rows func([]row) []row
	n    int64
}

func (f *alteredFile) Read() ([]row, error) {
	rows, err := f.File.Read()
	if len(rows) > 0 {
		rows = f.rows(rows)
	}
	f.n += int64(len(rows))
	return rows, err
}

func (f *alteredFile) Rows() int64 { return f.n }
