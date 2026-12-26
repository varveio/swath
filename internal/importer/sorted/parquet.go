// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import (
	"context"
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"slices"
	"strings"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"
	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/schema"
)

// Setter sets a value, not null, of a row as read, E.
type Setter[E any] func(e *E, v parquet.Value, ar *Arena) error

// parquetReader reads a Parquet file's rows.
type parquetReader[P, E any] struct {
	path  string
	check func(*E) (*schema.Row[P], error)
	f     *os.File
	r     *parquet.Reader
	sets  []Setter[E] // by column index; nil: not read
	cols  []Column    // those read
	e     E           // the row being read
	buf   []parquet.Row
	at, n int
	row   int64 // the rows read
	rows  int64 // the rows the footer declares
}

// openParquet opens the Parquet file at path, reading its footer.
func openParquet(path string) (*os.File, *parquet.File, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, nil, err
	}
	st, err := f.Stat()
	if err == nil {
		var pf *parquet.File
		if pf, err = parquet.OpenFile(f, st.Size(), parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true)); err == nil {
			return f, pf, nil
		}
		err = fmt.Errorf("%s: %w", path, err)
	}
	_ = f.Close()
	return nil, nil, err
}

// OpenParquet opens the Parquet file at path, a report's own or one duckdb
// sorted: bind is how a column is read (nil: it is not), or why it cannot
// be, and check is the dataset's row of one as read, nil when it is not kept.
func OpenParquet[P, E any](path string, bind func(parquet.LeafColumn) (Setter[E], error), check func(*E) (*schema.Row[P], error)) (_ File[P], err error) {
	f, pf, err := openParquet(path)
	if err != nil {
		return nil, err
	}
	defer func() {
		if err != nil {
			_ = f.Close()
		}
	}()
	s := &parquetReader[P, E]{path: path, check: check, f: f, buf: make([]parquet.Row, 256), rows: pf.NumRows()}
	cols := pf.Schema().Columns()
	s.sets = make([]Setter[E], len(cols))
	for _, c := range cols {
		leaf, ok := pf.Schema().Lookup(c...)
		if !ok || len(c) != 1 {
			continue // nested: no field of a report
		}
		if s.sets[leaf.ColumnIndex], err = bind(leaf); err == nil && s.sets[leaf.ColumnIndex] != nil && leaf.MaxRepetitionLevel > 0 {
			err = errors.New("repeated")
		}
		if err != nil {
			return nil, fmt.Errorf("%s: column %s: %w", path, c[0], err)
		}
		if s.sets[leaf.ColumnIndex] != nil {
			s.cols = append(s.cols, Column{Name: c[0], Type: leaf.Node.Type()})
		}
	}
	s.r = parquet.NewReader(pf)
	return s, nil
}

func (s *parquetReader[P, E]) Close() error { return errors.Join(s.r.Close(), s.f.Close()) }

// Columns are the columns read.
func (s *parquetReader[P, E]) Columns() []Column { return s.cols }

// Rows is the rows read, those not kept included.
func (s *parquetReader[P, E]) Rows() int64 { return s.row }

func (s *parquetReader[P, E]) Read() ([]schema.Row[P], error) {
	rows := make([]schema.Row[P], 0, BatchRows)
	var ar Arena
	for read := 0; read < BatchRows; read++ {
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
		s.row++
		r, err := s.rowOf(s.buf[s.at], &ar)
		if err != nil {
			return nil, fmt.Errorf("%s: row %d: %w", s.path, s.row, err)
		}
		if s.at++; r != nil {
			rows = append(rows, *r)
		}
	}
	return rows, nil
}

func (s *parquetReader[P, E]) rowOf(values parquet.Row, ar *Arena) (*schema.Row[P], error) {
	var zero E
	s.e = zero
	for _, v := range values {
		if set := s.sets[v.Column()]; set != nil && !v.IsNull() {
			if err := set(&s.e, v, ar); err != nil {
				return nil, err
			}
		}
	}
	return s.check(&s.e)
}

// ValueKind is what a field's values are.
type ValueKind uint8

const (
	Text ValueKind = iota
	Int
	Time // read as UTC epoch microseconds
	Flag
)

// Int64s checks that a column of type t holds values of kind, and returns
// how its integers, an Int's or a Time's, are read. epoch takes a Time in
// plain INT64 for microseconds, as swath's own SQL writes one.
func Int64s(t parquet.Type, kind ValueKind, epoch bool) (func(parquet.Value) (int64, error), error) {
	var what string
	switch k := t.Kind(); kind {
	case Text:
		if k == parquet.ByteArray || k == parquet.FixedLenByteArray {
			return nil, nil
		}
		what = "a string"
	case Int:
		plain, u := integer(t)
		switch {
		case !plain:
		case k == parquet.Int64 && u:
			return func(v parquet.Value) (int64, error) {
				if v.Int64() < 0 {
					return 0, fmt.Errorf("%w: %d is past int64", importer.ErrMalformed, v.Uint64())
				}
				return v.Int64(), nil
			}, nil
		case k == parquet.Int64:
			return plainInt64, nil
		case k == parquet.Int32 && u:
			return func(v parquet.Value) (int64, error) { return int64(v.Uint32()), nil }, nil
		case k == parquet.Int32:
			return func(v parquet.Value) (int64, error) { return int64(v.Int32()), nil }, nil
		}
		what = "an integer"
	case Time:
		if f := micros(t, epoch); f != nil {
			return f, nil
		}
		what = "a timestamp"
	case Flag:
		if k == parquet.Boolean {
			return nil, nil
		}
		what = "a boolean"
	}
	return nil, fmt.Errorf("type %s is not %s", t, what)
}

// integer reports whether a type's integers are just that, not a decimal's
// or a time's, and whether they are unsigned.
func integer(t parquet.Type) (plain, unsigned bool) {
	if lt := t.LogicalType(); lt != nil && lt.Value != nil {
		i, ok := lt.Value.(*format.IntType)
		return ok, ok && !i.IsSigned
	}
	ct := t.ConvertedType()
	if ct == nil {
		return true, false
	}
	unsigned = *ct >= deprecated.Uint8 && *ct <= deprecated.Uint64
	return unsigned || *ct >= deprecated.Int8 && *ct <= deprecated.Int64, unsigned
}

func plainInt64(v parquet.Value) (int64, error) { return v.Int64(), nil }

// micros is how a time column's values are read as epoch microseconds: a
// TIMESTAMP's of any unit (or its converted type), INT96, a DATE's (its
// midnight, UTC), or with epoch plain INT64 microseconds; nil for any other type. A time past int64
// microseconds is refused, and a nanosecond one before 1970 truncates to
// the microsecond at or before it.
func micros(t parquet.Type, epoch bool) func(parquet.Value) (int64, error) {
	var ts *format.TimestampType
	if lt := t.LogicalType(); lt != nil {
		ts, _ = lt.Value.(*format.TimestampType)
	}
	ct := t.ConvertedType()
	switch k := t.Kind(); {
	case k == parquet.Int96:
		return func(v parquet.Value) (int64, error) { return int96Micros(v.Int96()) }
	case k == parquet.Int32 && date(t):
		return dateMicros
	case k != parquet.Int64:
		return nil
	case ts != nil && ts.Unit.Value.Duration() == time.Nanosecond:
		return nanosMicros
	case ts != nil && ts.Unit.Value.Duration() == time.Millisecond, ts == nil && ct != nil && *ct == deprecated.TimestampMillis:
		return millisMicros
	case ts != nil, ct != nil && *ct == deprecated.TimestampMicros, epoch:
		return plainInt64
	}
	return nil
}

// date reports whether a type is DATE, or its converted type.
func date(t parquet.Type) bool {
	if lt := t.LogicalType(); lt != nil && lt.Value != nil {
		_, ok := lt.Value.(*format.DateType)
		return ok
	}
	ct := t.ConvertedType()
	return ct != nil && *ct == deprecated.Date
}

const dayMicros = 86_400_000_000

func dateMicros(v parquet.Value) (int64, error) {
	day := int64(v.Int32())
	if day > math.MaxInt64/dayMicros || day < math.MinInt64/dayMicros {
		return 0, fmt.Errorf("%w: date %d days from 1970 is past the microseconds a time holds", importer.ErrMalformed, day)
	}
	return day * dayMicros, nil
}

func millisMicros(v parquet.Value) (int64, error) {
	ms := v.Int64()
	if ms > math.MaxInt64/1000 || ms < math.MinInt64/1000 {
		return 0, fmt.Errorf("%w: time %d ms is past the microseconds a time holds", importer.ErrMalformed, ms)
	}
	return ms * 1000, nil
}

func nanosMicros(v parquet.Value) (int64, error) {
	ns := v.Int64()
	us := ns / 1000
	if ns%1000 < 0 {
		us--
	}
	return us, nil
}

// int96Micros converts an INT96 timestamp (nanoseconds of the day, then
// the Julian day) to epoch microseconds: nanoseconds past a day's, or a
// day past int64 microseconds, are refused.
func int96Micros(i deprecated.Int96) (int64, error) {
	const unixJulianDay = 2440588
	nanos := uint64(i[1])<<32 | uint64(i[0])
	day := int64(i[2]) - unixJulianDay
	if nanos >= dayMicros*1000 {
		return 0, fmt.Errorf("%w: INT96 time of %d nanoseconds in a day", importer.ErrMalformed, nanos)
	}
	// 0 <= us < dayMicros, and day >= -unixJulianDay: only a day far
	// past 1970 overflows.
	us := int64(nanos / 1000)
	if day > (math.MaxInt64-us)/dayMicros {
		return 0, fmt.Errorf("%w: INT96 time of Julian day %d is past the microseconds a time holds", importer.ErrMalformed, i[2])
	}
	return day*dayMicros + us, nil
}

// Column is a top-level column of a Parquet file; Type is nil for one that
// is nested or repeated, which no row of a dataset holds.
type Column struct {
	Name string
	Type parquet.Type
}

// Columns are the columns of the Parquet file at path, in its order.
func Columns(path string) ([]Column, error) {
	f, pf, err := openParquet(path)
	if err != nil {
		return nil, err
	}
	defer f.Close()
	var out []Column
	for _, field := range pf.Schema().Fields() {
		c := Column{Name: field.Name()}
		if field.Leaf() && !field.Repeated() {
			c.Type = field.Type()
		}
		out = append(out, c)
	}
	return out, nil
}

// checkInputs opens the Parquet files at paths, a report's, each once: open
// refuses one for its columns, and one whose columns read are not of the first
// one's types is refused too: duckdb reads files together as it reads the
// first, a value of another type cast.
func checkInputs[P any](ctx context.Context, files []importer.File, paths []string, open func(path string) (File[P], error)) error {
	var first []Column
	for i, path := range paths {
		if ctx.Err() != nil {
			return context.Cause(ctx)
		}
		f, err := open(path)
		if err == nil {
			cols := f.Columns()
			if err = f.Close(); i == 0 {
				first = cols
			} else if err == nil {
				err = sameColumns(first, cols, files[0].Key)
			}
		}
		if err != nil {
			return fmt.Errorf("%s: %w", files[i].Key, err)
		}
	}
	return nil
}

// sameColumns refuses cols that are not of the types of first, those of the
// file name.
func sameColumns(first, cols []Column, name string) error {
	for _, want := range first {
		typ := "missing"
		if i := slices.IndexFunc(cols, func(c Column) bool { return strings.EqualFold(c.Name, want.Name) }); i >= 0 {
			typ = cols[i].Type.String()
		}
		if typ != want.Type.String() {
			return fmt.Errorf("column %s is %s, and %s in %s", want.Name, typ, want.Type, name)
		}
	}
	return nil
}

// Footer is what a Parquet file's footer says of its rows, before any is
// read: how many, and, when Known, a range that holds the values of a
// column, by its row groups' statistics (min_value and max_value).
type Footer struct {
	Rows     int64
	Min, Max string
	Known    bool
}

// footers is how many footers are read at once: each is a request or two.
const footers = 32

// ReadFooters reads the footers of a report's files, for column key: of
// those from copies, in the bucket.
func ReadFooters(ctx context.Context, from *importer.Fetcher, files []importer.File, key string) ([]Footer, error) {
	out := make([]Footer, len(files))
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(footers)
	for i := range files {
		g.Go(func() (err error) {
			if ctx.Err() != nil {
				return context.Cause(ctx)
			}
			name := files[i].Path
			if name == "" {
				obj, err := from.Open(ctx, i)
				if err != nil {
					return err
				}
				defer obj.Close()
				out[i], err = readFooter(obj.WithContext(ctx), obj.Size(), files[i].Key, key)
				return err
			}
			f, err := os.Open(name)
			if err != nil {
				return err
			}
			defer f.Close()
			st, err := f.Stat()
			if err != nil {
				return err
			}
			out[i], err = readFooter(f, st.Size(), name, key)
			return err
		})
	}
	return out, g.Wait()
}

// readFooter reads the footer of the file name, size bytes at r, by one read
// unless it is a long one: the start of the file is checked when it is opened
// for its rows.
func readFooter(r io.ReaderAt, size int64, name, key string) (f Footer, err error) {
	pf, err := parquet.OpenFile(r, size, parquet.SkipMagicBytes(true), parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true),
		parquet.OptimisticRead(true), parquet.ReadBufferSize(64<<10))
	if err != nil {
		return f, fmt.Errorf("%s: %w", name, err)
	}
	f.Rows = pf.NumRows()
	leaf, ok := pf.Schema().Lookup(key)
	if !ok {
		return f, nil
	}
	for i, rg := range pf.Metadata().RowGroups {
		s := rg.Columns[leaf.ColumnIndex].MetaData.Statistics
		if s.MinValue == nil || s.MaxValue == nil {
			return Footer{Rows: f.Rows}, nil
		}
		lo, hi := string(s.MinValue), string(s.MaxValue)
		if i == 0 {
			f.Min, f.Max, f.Known = lo, hi, true
		}
		f.Min, f.Max = min(f.Min, lo), max(f.Max, hi)
	}
	return f, nil
}
