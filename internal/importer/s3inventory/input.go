// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
)

// files are the inventory's files, as the stream path reads them.
func (im *job) files(ctx context.Context, from *importer.Fetcher) (sorted.Files[Object], error) {
	fs := sorted.Files[Object]{From: from, Open: im.openInput, Workers: im.opt.Workers, Log: im.opt.Log}
	for _, f := range im.inv.Files {
		fs.Names = append(fs.Names, f.Key)
	}
	if im.inv.Format == FormatParquet && im.opt.Mode != sorted.ModeRange {
		footers, err := sorted.ReadFooters(ctx, from, im.inv.Files, "key")
		if err != nil {
			return fs, err
		}
		fs.Span = func(i int) (lo, hi string, ok bool) { return footers[i].Min, footers[i].Max, footers[i].Known }
	}
	return fs, nil
}

// openInput opens input file i: CSV and Parquet natively, ORC through
// duckdb (written in its order to a staged Parquet file, its row count
// checked on reading back).
func (im *job) openInput(ctx context.Context, i int) (sorted.Input[Object], error) {
	f := im.inv.Files[i]
	switch im.inv.Format {
	case FormatCSV:
		return openCSV(f.Path, im.inv, &im.rules)
	case FormatParquet:
		return openParquet(f.Path, &im.rules, &im.inv.present)
	case FormatORC:
		return im.openORC(ctx, i)
	}
	return nil, fmt.Errorf("%s: format %s", f.Path, im.inv.Format)
}

// openORC transcodes ORC input file i through duckdb to a staged Parquet
// file and opens it.
func (im *job) openORC(ctx context.Context, i int) (sorted.Input[Object], error) {
	d, err := im.duckdb(ctx)
	if err != nil {
		return nil, err
	}
	name := fmt.Sprintf("orc-%06d", i)
	out := filepath.Join(im.scratch, name+".parquet")
	// Its own spill directory: the workers transcode at once, and duckdb
	// before 2.0 corrupts the spill files of another process in its
	// directory.
	s := im.orcSession()
	s.TempName = name
	// Every entry, none dropped in SQL: the Go side checks and filters
	// each, and counts them against the rows written.
	n, err := d.Transcode(ctx, s, sourceSQL(im.inv, []string{im.inv.Files[i].Path}, false, nil), out)
	if err != nil {
		_ = os.Remove(out)
		return nil, err
	}
	rd, err := openParquet(out, &im.rules, nil)
	if err != nil {
		_ = os.Remove(out)
		return nil, err
	}
	return &stagedReader{File: rd, path: out, want: n}, nil
}

// orcSession is an ORC file's transcode: the stream path's workers read
// up to one file each at once, so each takes its share of the workers'
// threads and of sorted.DuckBudget.
func (im *job) orcSession() importer.Session {
	par := max(1, min(im.opt.Workers, len(im.inv.Files)))
	return importer.Session{Threads: max(1, im.opt.Workers/par), Memory: max(importer.MinMemory, sorted.DuckBudget/int64(par))}
}

// stagedReader is a staged file's reader: it checks the rows read are
// the rows duckdb wrote, and removes the file when closed.
type stagedReader struct {
	sorted.File[Object]
	path string
	want int64
}

func (s *stagedReader) Read() ([]Row, error) {
	rows, err := s.File.Read()
	if errors.Is(err, io.EOF) && s.Rows() != s.want {
		return nil, &dataset.InvariantError{Reason: fmt.Sprintf("duckdb wrote %d rows to %s, %d were read back", s.want, s.path, s.Rows())}
	}
	return rows, err
}

func (s *stagedReader) Close() error {
	err := s.File.Close()
	_ = os.Remove(s.path)
	return err
}
