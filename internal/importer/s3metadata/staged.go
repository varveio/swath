// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3metadata

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
)

// stagedReader reads the rows of a file duckdb sorted (selectSQL's
// columns), each checked (entry.check).
type stagedReader struct {
	path   string
	bucket string
	f      *os.File
	r      *parquet.Reader
	cols   []*column // by column index; nil: not one of the table's
	buf    []parquet.Row
	at, n  int
	row    int64 // the rows read
	rows   int64 // the rows the footer declares
}

func openStaged(path, bucket string) (_ *stagedReader, err error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
		}
	}()
	st, err := f.Stat()
	if err != nil {
		return nil, err
	}
	pf, err := parquet.OpenFile(f, st.Size(), parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true))
	if err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	s := &stagedReader{path: path, bucket: bucket, f: f, buf: make([]parquet.Row, 256), rows: pf.NumRows()}
	s.cols = make([]*column, len(pf.Schema().Columns()))
	for i := range columns {
		if leaf, ok := pf.Schema().Lookup(columns[i].name); ok {
			s.cols[leaf.ColumnIndex] = &columns[i]
		}
	}
	s.r = parquet.NewReader(pf)
	return s, nil
}

func (s *stagedReader) Close() error { return errors.Join(s.r.Close(), s.f.Close()) }

// Rows is the rows read.
func (s *stagedReader) Rows() int64 { return s.row }

func (s *stagedReader) Read() ([]Row, error) {
	rows := make([]Row, 0, sorted.BatchRows)
	var ar sorted.Arena
	for len(rows) < sorted.BatchRows {
		if s.at == s.n {
			n, err := s.r.ReadRows(s.buf)
			if err != nil && !errors.Is(err, io.EOF) {
				return nil, fmt.Errorf("%s: %w", s.path, err)
			}
			s.at, s.n = 0, n
			if n == 0 {
				if s.row != s.rows { // pages that end early: not the file's end
					return nil, fmt.Errorf("%w: %s: %d rows, its footer declares %d", importer.ErrMalformed, s.path, s.row, s.rows)
				}
				if len(rows) == 0 {
					return nil, io.EOF
				}
				return rows, nil
			}
		}
		var e entry
		for _, v := range s.buf[s.at] {
			if c := v.Column(); c >= 0 && c < len(s.cols) && s.cols[c] != nil && !v.IsNull() {
				s.cols[c].set(&e, v, &ar)
			}
		}
		s.at++
		s.row++
		if err := e.check(s.bucket); err != nil {
			return nil, err
		}
		rows = append(rows, e.row)
	}
	return rows, nil
}
