// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"errors"
	"fmt"
	"io"
	"math"
	"os"
	"time"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
)

// parquetMode is what a Parquet file holds, which decides how its values
// are read.
type parquetMode uint8

const (
	// parquetInventory: an S3 Inventory Parquet file. Times must carry a
	// timestamp annotation (or be INT96); the rules apply.
	parquetInventory parquetMode = iota
	// parquetStaged: a file the DuckDB runner wrote (keys decoded, times
	// as unannotated INT64 epoch microseconds); the rules apply.
	parquetStaged
	// parquetPart: a part this import wrote (its ETags as written); the
	// rules apply, and keep every row they kept before.
	parquetPart
)

// parquetReader reads a Parquet file's rows, its columns matched to the
// inventory's fields by name (fieldOf); other columns are ignored.
type parquetReader struct {
	name  string
	f     *os.File
	r     *parquet.Reader
	mode  parquetMode
	rules *rules
	field []int         // by column index: the field, or -1
	unit  []timeUnit    // by column index: a time's unit
	seen  [nFields]bool // the fields it has a column of
	buf   []parquet.Row
	at, n int
	row   int64 // the rows read
	rows  int64 // the rows its footer declares
}

// openParquet opens a Parquet file to read in mode. declared, for an
// inventory's file, is the fields the manifest's schema has: it names the
// columns read, as it names the SQL path's (a column of another field is
// not read, and a field the file has no column of is refused, not read as
// nulls).
func openParquet(path string, mode parquetMode, r *rules, declared *[nFields]bool) (_ *parquetReader, err error) {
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
	p := &parquetReader{name: path, f: f, mode: mode, rules: r, buf: make([]parquet.Row, 256), rows: pf.NumRows()}
	cols := pf.Schema().Columns()
	p.field = make([]int, len(cols))
	p.unit = make([]timeUnit, len(cols))
	for i := range p.field {
		p.field[i] = -1
	}
	for _, col := range cols {
		leaf, ok := pf.Schema().Lookup(col...)
		if !ok || len(col) != 1 {
			continue // nested: no inventory field
		}
		fi := fieldOf(col[0])
		if fi < 0 {
			continue
		}
		if p.seen[fi] {
			return nil, fmt.Errorf("%s: two columns are %s", path, fields[fi].name)
		}
		p.seen[fi] = true
		if leaf.MaxRepetitionLevel > 0 {
			return nil, fmt.Errorf("%s: column %s is repeated", path, col[0])
		}
		if err := p.bind(leaf, fi); err != nil {
			return nil, fmt.Errorf("%s: column %s: %w", path, col[0], err)
		}
	}
	if !p.seen[fKey] {
		return nil, fmt.Errorf("%s: no key column", path)
	}
	if declared != nil {
		for c, fi := range p.field {
			if fi >= 0 && !declared[fi] {
				p.field[c], p.seen[fi] = -1, false
			}
		}
		for fi, d := range declared {
			if d && !p.seen[fi] {
				return nil, fmt.Errorf("%s: no %s column, which the manifest's schema has", path, fields[fi].name)
			}
		}
	}
	p.r = parquet.NewReader(pf)
	return p, nil
}

// bind checks column leaf's type against field fi's kind and records how
// it is read.
func (p *parquetReader) bind(leaf parquet.LeafColumn, fi int) error {
	t := leaf.Node.Type()
	k := t.Kind()
	var ok bool
	var what string
	switch fields[fi].kind {
	case kindString:
		ok, what = k == parquet.ByteArray || k == parquet.FixedLenByteArray, "a string"
	case kindInt:
		ok, what = k == parquet.Int64 || k == parquet.Int32, "an integer"
	case kindBool:
		ok, what = k == parquet.Boolean, "a boolean"
	case kindTime:
		u, err := timeUnitOf(t, p.mode == parquetStaged)
		if err != nil {
			return err
		}
		ok, p.unit[leaf.ColumnIndex] = true, u
	}
	if !ok {
		return fmt.Errorf("type %s, not %s", t, what)
	}
	p.field[leaf.ColumnIndex] = fi
	return nil
}

// timeUnit is what a time column's values count.
type timeUnit uint8

const (
	unitMicros timeUnit = iota
	unitMillis
	unitNanos
	unitInt96
)

// timeUnitOf is a time column's unit: a TIMESTAMP of any unit (or its
// converted type), INT96, or, in a staged file, INT64 microseconds.
func timeUnitOf(t parquet.Type, staged bool) (timeUnit, error) {
	var ts *format.TimestampType
	if lt := t.LogicalType(); lt != nil {
		ts, _ = lt.Value.(*format.TimestampType)
	}
	switch k := t.Kind(); {
	case k == parquet.Int96:
		return unitInt96, nil
	case k != parquet.Int64:
	case ts != nil:
		switch ts.Unit.Value.Duration() {
		case time.Millisecond:
			return unitMillis, nil
		case time.Nanosecond:
			return unitNanos, nil
		}
		return unitMicros, nil
	case t.ConvertedType() != nil && *t.ConvertedType() == deprecated.TimestampMillis:
		return unitMillis, nil
	case t.ConvertedType() != nil && *t.ConvertedType() == deprecated.TimestampMicros:
		return unitMicros, nil
	case staged: // DuckDB's epoch microseconds, a plain (or INT-annotated) INT64
		return unitMicros, nil
	}
	return 0, fmt.Errorf("type %s is not a timestamp", t)
}

// micros is a time value in unit u as epoch microseconds; a time past
// int64 microseconds is refused, and a nanosecond one before 1970
// truncates to the microsecond at or before it.
func (u timeUnit) micros(v parquet.Value) (int64, error) {
	switch u {
	case unitMillis:
		ms := v.Int64()
		if ms > math.MaxInt64/1000 || ms < math.MinInt64/1000 {
			return 0, fmt.Errorf("%w: time %d ms is past the microseconds a time holds", importer.ErrMalformed, ms)
		}
		return ms * 1000, nil
	case unitNanos:
		ns := v.Int64()
		us := ns / 1000
		if ns%1000 < 0 {
			us--
		}
		return us, nil
	case unitInt96:
		return int96Micros(v.Int96())
	}
	return v.Int64(), nil
}

// int96Micros converts an INT96 timestamp (nanoseconds of the day, then
// the Julian day) to epoch microseconds: nanoseconds past a day's, or a
// day past int64 microseconds, are refused.
func int96Micros(i deprecated.Int96) (int64, error) {
	const unixJulianDay, dayMicros = 2440588, 86_400_000_000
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

func (p *parquetReader) Close() error { return errors.Join(p.r.Close(), p.f.Close()) }

// Rows is the rows read, those the rules dropped included.
func (p *parquetReader) Rows() int64 { return p.row }

func (p *parquetReader) Read() ([]Row, error) {
	rows := make([]Row, 0, batchRows)
	var ar sorted.Arena
	for read := 0; read < batchRows; {
		if p.at == p.n {
			n, err := p.r.ReadRows(p.buf)
			if err != nil && !errors.Is(err, io.EOF) {
				return nil, fmt.Errorf("%s: %w", p.name, err)
			}
			p.at, p.n = 0, n
			if n == 0 {
				if p.row != p.rows { // pages that end early: not the file's end
					return nil, fmt.Errorf("%w: %s: %d rows, its footer declares %d", importer.ErrMalformed, p.name, p.row, p.rows)
				}
				if len(rows) == 0 {
					return nil, io.EOF
				}
				return rows, nil
			}
		}
		for ; p.at < p.n && read < batchRows; p.at++ {
			read++
			p.row++
			e := entry{hasLatestCol: p.seen[fIsLatest], hasMarkerCol: p.seen[fIsDeleteMarker]}
			if err := p.fill(&e, p.buf[p.at], &ar); err != nil {
				return nil, fmt.Errorf("%s: row %d: %w", p.name, p.row, err)
			}
			keep, err := p.rules.apply(&e)
			if err != nil {
				return nil, fmt.Errorf("%s: row %d: %w", p.name, p.row, err)
			}
			if keep {
				rows = append(rows, e.row)
			}
		}
	}
	return rows, nil
}

// fill sets e from a row's values.
func (p *parquetReader) fill(e *entry, row parquet.Row, ar *sorted.Arena) error {
	var err error
	o := &e.row.Data
	for _, v := range row {
		c := v.Column()
		if c < 0 || c >= len(p.field) {
			continue
		}
		f := p.field[c]
		if f < 0 || v.IsNull() {
			continue
		}
		switch f {
		case fKey:
			e.row.Key = ar.Str(v.ByteArray())
		case fBucket:
			e.bucket = v.ByteArray()
		case fETag:
			if p.mode == parquetPart {
				o.ETag = ar.Str(v.ByteArray())
			} else {
				o.ETag = ar.Str(stripQuotes(v.ByteArray()))
			}
		case fVersionID:
			o.VersionID = ar.Str(v.ByteArray())
		case fStorageClass:
			o.StorageClass = ar.Str(v.ByteArray())
		case fChecksumAlgorithm:
			o.ChecksumAlgorithm = ar.Str(v.ByteArray())
		case fReplication:
			o.Replication = ar.Str(v.ByteArray())
		case fEncryption:
			o.Encryption = ar.Str(v.ByteArray())
		case fLockMode:
			o.LockMode = ar.Str(v.ByteArray())
		case fLegalHold:
			o.LegalHold = ar.Str(v.ByteArray())
		case fTiering:
			o.TieringTier = ar.Str(v.ByteArray())
		case fBucketKey:
			o.BucketKeyState = ar.Str(v.ByteArray())
		case fIsLatest:
			o.IsLatest, e.hasLatest = v.Boolean(), true
		case fIsDeleteMarker:
			o.DeleteMarker, e.hasMarker = v.Boolean(), true
		case fMultipart:
			o.Multipart, o.HasMultipart = v.Boolean(), true
		case fSize:
			if v.Kind() == parquet.Int32 {
				o.Size = int64(v.Int32())
			} else {
				o.Size = v.Int64()
			}
			o.HasSize = true
		case fLastModified:
			o.Mtime, err = p.unit[c].micros(v)
			o.HasMtime = true
		case fRetainUntil:
			o.RetainUntil, err = p.unit[c].micros(v)
			o.HasRetainUntil = true
		case fTieringRefDate:
			o.TieringRefDate, err = p.unit[c].micros(v)
			o.HasTieringRefDate = true
		}
		if err != nil {
			return err
		}
	}
	return nil
}
