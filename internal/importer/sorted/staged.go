// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"errors"
	"fmt"
	"io"
	"os"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/schema"
)

// Setter sets a value, not null, of a row as read, E.
type Setter[E any] func(e *E, v parquet.Value, ar *Arena)

// stagedReader reads the rows of a file duckdb sorted.
type stagedReader[P, E any] struct {
	path  string
	check func(*E) (schema.Row[P], error)
	f     *os.File
	r     *parquet.Reader
	sets  []Setter[E] // by column index; nil: not read
	buf   []parquet.Row
	at, n int
	row   int64 // the rows read
	rows  int64 // the rows the footer declares
}

// OpenStaged opens the file at path, which duckdb wrote of a Source's
// Select: set is how a column, by its name, is read (nil: it is not), and
// check the dataset's row of one as read.
func OpenStaged[P, E any](path string, set func(column string) Setter[E], check func(*E) (schema.Row[P], error)) (_ File[P], err error) {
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
	s := &stagedReader[P, E]{path: path, check: check, f: f, buf: make([]parquet.Row, 256), rows: pf.NumRows()}
	for _, c := range pf.Schema().Columns() { // in the order of their indexes, each one name deep
		s.sets = append(s.sets, set(c[0]))
	}
	s.r = parquet.NewReader(pf)
	return s, nil
}

func (s *stagedReader[P, E]) Close() error { return errors.Join(s.r.Close(), s.f.Close()) }

// Rows is the rows read.
func (s *stagedReader[P, E]) Rows() int64 { return s.row }

func (s *stagedReader[P, E]) Read() ([]schema.Row[P], error) {
	rows := make([]schema.Row[P], 0, BatchRows)
	var ar Arena
	for len(rows) < BatchRows {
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
		var e E
		for _, v := range s.buf[s.at] {
			if set := s.sets[v.Column()]; set != nil && !v.IsNull() {
				set(&e, v, &ar)
			}
		}
		s.at++
		s.row++
		r, err := s.check(&e)
		if err != nil {
			return nil, err
		}
		rows = append(rows, r)
	}
	return rows, nil
}
