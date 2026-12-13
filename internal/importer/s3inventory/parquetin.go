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
	// parquetPart: a part this import wrote; rows are taken verbatim,
	// only checked.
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
	field []int                                // by column index: the field, or -1
	conv  []func(parquet.Value) (int64, error) // by column index: a time's microseconds
	seen  [nFields]bool                        // the fields it has a column of
	buf   []parquet.Row
	at, n int
	row   int64 // the rows read
	rows  int64 // the rows its footer declares
}

func openParquet(path string, mode parquetMode, r *rules) (*parquetReader, error) {
	f, err := os.Open(path)
	if err != nil {
		return nil, err
	}
	st, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	pf, err := parquet.OpenFile(f, st.Size(), parquet.SkipPageIndex(true), parquet.SkipBloomFilters(true))
	if err != nil {
		_ = f.Close()
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	p := &parquetReader{name: path, f: f, mode: mode, rules: r, buf: make([]parquet.Row, 256), rows: pf.NumRows()}
	cols := pf.Schema().Columns()
	p.field = make([]int, len(cols))
	p.conv = make([]func(parquet.Value) (int64, error), len(cols))
	for i := range p.field {
		p.field[i] = -1
	}
	seen := [nFields]bool{}
	for _, path := range cols {
		leaf, ok := pf.Schema().Lookup(path...)
		if !ok || len(path) != 1 {
			continue // nested: no inventory field
		}
		fi := fieldOf(path[0])
		if fi < 0 {
			continue
		}
		if seen[fi] {
			_ = f.Close()
			return nil, fmt.Errorf("%s: two columns are %s", p.name, fields[fi].name)
		}
		seen[fi] = true
		if leaf.MaxRepetitionLevel > 0 {
			_ = f.Close()
			return nil, fmt.Errorf("%s: column %s is repeated", p.name, path[0])
		}
		if err := p.bind(leaf, fi); err != nil {
			_ = f.Close()
			return nil, fmt.Errorf("%s: column %s: %w", p.name, path[0], err)
		}
	}
	if !seen[fKey] {
		_ = f.Close()
		return nil, fmt.Errorf("%s: no key column", p.name)
	}
	p.seen, p.r = seen, parquet.NewReader(pf)
	return p, nil
}

// bind checks column leaf's type against field fi's kind and records how
// it is read.
func (p *parquetReader) bind(leaf parquet.LeafColumn, fi int) error {
	t := leaf.Node.Type()
	k := t.Kind()
	want := func(ok bool, what string) error {
		if !ok {
			return fmt.Errorf("type %s, not %s", t, what)
		}
		p.field[leaf.ColumnIndex] = fi
		return nil
	}
	switch fields[fi].kind {
	case kindString:
		return want(k == parquet.ByteArray || k == parquet.FixedLenByteArray, "a string")
	case kindInt:
		return want(k == parquet.Int64 || k == parquet.Int32, "an integer")
	case kindBool:
		return want(k == parquet.Boolean, "a boolean")
	}
	// kindTime
	conv, err := timeConversion(t, p.mode == parquetStaged)
	if err != nil {
		return err
	}
	p.conv[leaf.ColumnIndex] = conv
	return want(true, "")
}

// timeConversion reads a time column's values as epoch microseconds: a
// TIMESTAMP of any unit (or its converted type), INT96, or, in a staged
// file, INT64 microseconds. A time past int64 microseconds is refused.
func timeConversion(t parquet.Type, staged bool) (func(parquet.Value) (int64, error), error) {
	scale := func(unit time.Duration) func(parquet.Value) (int64, error) {
		switch unit {
		case time.Millisecond:
			return func(v parquet.Value) (int64, error) {
				ms := v.Int64()
				if ms > math.MaxInt64/1000 || ms < math.MinInt64/1000 {
					return 0, fmt.Errorf("%w: time %d ms is past the microseconds a time holds", importer.ErrMalformed, ms)
				}
				return ms * 1000, nil
			}
		case time.Nanosecond:
			return func(v parquet.Value) (int64, error) { return floorDiv(v.Int64(), 1000), nil }
		}
		return func(v parquet.Value) (int64, error) { return v.Int64(), nil }
	}
	var ts *format.TimestampType
	if lt := t.LogicalType(); lt != nil {
		ts, _ = lt.Value.(*format.TimestampType)
	}
	switch k := t.Kind(); {
	case k == parquet.Int96:
		return func(v parquet.Value) (int64, error) { return int96Micros(v.Int96()) }, nil
	case k != parquet.Int64:
	case ts != nil:
		return scale(ts.Unit.Value.Duration()), nil
	case t.ConvertedType() != nil && *t.ConvertedType() == deprecated.TimestampMillis:
		return scale(time.Millisecond), nil
	case t.ConvertedType() != nil && *t.ConvertedType() == deprecated.TimestampMicros:
		return scale(time.Microsecond), nil
	case staged: // DuckDB's epoch microseconds, a plain (or INT-annotated) INT64
		return scale(time.Microsecond), nil
	}
	return nil, fmt.Errorf("type %s is not a timestamp", t)
}

// floorDiv divides rounding toward negative infinity, so a time before
// 1970 truncates to the microsecond at or before it.
func floorDiv(a, b int64) int64 {
	q := a / b
	if a%b != 0 && (a < 0) != (b < 0) {
		q--
	}
	return q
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

func (p *parquetReader) Read() ([]Row, error) {
	rows := make([]Row, 0, batchRows)
	var ar arena
	for read := 0; read < batchRows; {
		if p.at == p.n {
			n, err := p.r.ReadRows(p.buf)
			p.at, p.n = 0, n
			if n == 0 {
				if err == nil || errors.Is(err, io.EOF) {
					if p.row != p.rows { // pages that end early: not the file's end
						return nil, fmt.Errorf("%w: %s: %d rows, its footer declares %d", importer.ErrMalformed, p.name, p.row, p.rows)
					}
					if len(rows) == 0 {
						return nil, io.EOF
					}
					return rows, nil
				}
				return nil, fmt.Errorf("%s: %w", p.name, err)
			}
		}
		for ; p.at < p.n && read < batchRows; p.at++ {
			read++
			p.row++
			e := entry{hasLatestCol: p.seen[fIsLatest], hasMarkerCol: p.seen[fIsDeleteMarker], latestNull: true, markerNull: true}
			if err := p.fill(&e, p.buf[p.at], &ar); err != nil {
				return nil, fmt.Errorf("%s: row %d: %w", p.name, p.row, err)
			}
			keep, err := p.rules.apply(&e, p.mode == parquetPart)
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
func (p *parquetReader) fill(e *entry, row parquet.Row, ar *arena) error {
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
			e.row.Key = ar.str(v.ByteArray())
		case fBucket:
			e.bucket = view(v.ByteArray())
		case fETag:
			if p.mode == parquetPart {
				o.ETag = ar.str(v.ByteArray())
			} else {
				o.ETag = ar.str(stripQuotes(v.ByteArray()))
			}
		case fVersionID:
			o.VersionID = ar.str(v.ByteArray())
		case fStorageClass:
			o.StorageClass = ar.str(v.ByteArray())
		case fChecksumAlgorithm:
			o.ChecksumAlgorithm = ar.str(v.ByteArray())
		case fReplication:
			o.Replication = ar.str(v.ByteArray())
		case fEncryption:
			o.Encryption = ar.str(v.ByteArray())
		case fLockMode:
			o.LockMode = ar.str(v.ByteArray())
		case fLegalHold:
			o.LegalHold = ar.str(v.ByteArray())
		case fTiering:
			o.TieringTier = ar.str(v.ByteArray())
		case fBucketKey:
			o.BucketKeyState = ar.str(v.ByteArray())
		case fIsLatest:
			o.IsLatest, e.latestNull = v.Boolean(), false
		case fIsDeleteMarker:
			o.DeleteMarker, e.markerNull = v.Boolean(), false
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
			o.Mtime, err = p.conv[c](v)
			o.HasMtime = true
		case fRetainUntil:
			o.RetainUntil, err = p.conv[c](v)
			o.HasRetainUntil = true
		case fTieringRefDate:
			o.TieringRefDate, err = p.conv[c](v)
			o.HasTieringRefDate = true
		}
		if err != nil {
			return err
		}
	}
	return nil
}
