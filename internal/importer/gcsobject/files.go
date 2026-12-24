// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsobject

import (
	"context"
	"fmt"
	"math/bits"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/source"
)

// Reader reads Parquet files of one bucket's objects, with a column for the
// bucket and one for each of Fields.
type Reader struct {
	Bucket string
	Fields []Field
	Prefix string // of the names kept; the other rows are not counted
	// Versions keeps the noncurrent generations too. A name's rows are then
	// in order in a file, and from one to the next.
	Versions bool
	SeedFrom string // a prior dataset of Bucket, for the range path; "": none
}

// tally counts the rows read of Prefix's names.
type tally struct{ kept, noncurrent atomic.Int64 }

// Convert puts the files' rows in key order, by mode, as the dataset's
// parts (sorted.Encoder.Convert), and returns how many it kept, and passed
// over as noncurrent, as far as it read them when it fails. files are Encoder.Convert's, but for their Open.
func (r *Reader) Convert(ctx context.Context, enc *sorted.Encoder[Object], mode string, files sorted.Files[Object], c *sorted.Conversion) (parts []dataset.Part, kept, noncurrent int64, err error) {
	counts := make([]tally, len(files.Files)) // of each file's last reading
	files.Open = func(_ context.Context, i int) (sorted.Input[Object], error) {
		counts[i] = tally{}
		return r.open(files.Files[i].Path, "name", &counts[i])
	}
	parts, err = enc.Convert(ctx, mode, files, func(paths []string) (sorted.Source[Object], error) {
		counts = make([]tally, 1) // of the rows sorted, in place of the files'
		src := r.source(paths)
		src.Open = func(path string) (sorted.File[Object], error) { return r.open(path, "key", &counts[0]) }
		return src, nil
	}, c)
	for i := range counts {
		kept += counts[i].kept.Load()
		noncurrent += counts[i].noncurrent.Load()
	}
	if err != nil {
		return nil, kept, noncurrent, err
	}
	if written := sorted.Rows(parts); written != kept {
		err = &dataset.InvariantError{Reason: fmt.Sprintf("%d rows to import, %d written", kept, written)}
	}
	return parts, kept, noncurrent, err
}

// source is the files at paths as the range path sorts them: Prefix's rows, as
// the files have them, with the name, which a null must not take from the
// sort, as key.
func (r *Reader) source(paths []string) sorted.Source[Object] {
	exprs, columns := []string{"coalesce(name, '') AS key", "bucket"}, []string{"bucket"}
	for _, f := range r.Fields {
		columns = append(columns, f.Name)
		if f.Name != "name" {
			exprs = append(exprs, importer.Ident(f.Name))
		}
	}
	src := sorted.Source[Object]{
		Select:   "SELECT " + strings.Join(exprs, ", ") + " FROM " + importer.ReadParquet(paths),
		Columns:  columns,
		SeedFrom: r.SeedFrom,
		Seed:     source.Locator{Kind: "gcs", Root: "gs://" + r.Bucket, Container: r.Bucket},
	}
	if r.Prefix != "" {
		src.Select += " WHERE coalesce(name, '') = '' OR " + importer.UnderPrefix("name", r.Prefix)
	}
	if r.Versions {
		src.Within = []string{"generation"}
	}
	return src
}

// entry is a file's row as read: the object, its bucket, which of the
// fields it has a value of, and the first of them out of range.
type entry struct {
	row    Row
	bucket []byte
	has    uint64 // by the field's bit
	err    error
}

// open opens a file of the rows, counted in n, with the names in column key:
// one of a report's, or one duckdb sorted. A file without a column of a field is
// refused, not read as nulls.
func (r *Reader) open(path, key string, n *tally) (sorted.File[Object], error) {
	fields := r.Fields
	var deleted, must, columns uint64
	var bucket bool
	for i, c := range fields {
		switch {
		case c.Need:
			must |= 1 << i
		case c.Name == TimeDeleted && !r.Versions:
			deleted = 1 << i
		}
	}
	rd, err := sorted.OpenParquet(path, func(leaf parquet.LeafColumn) (sorted.Setter[entry], error) {
		if leaf.Path[0] == "bucket" {
			bucket = true
			_, err := sorted.Int64s(leaf.Node.Type(), sorted.Text, false)
			return func(e *entry, v parquet.Value, _ *sorted.Arena) error { e.bucket = v.ByteArray(); return nil }, err
		}
		i := slices.IndexFunc(fields, func(c Field) bool {
			if c.Name == "name" {
				return leaf.Path[0] == key
			}
			return leaf.Path[0] == c.Name
		})
		if i < 0 {
			return nil, nil
		}
		columns |= 1 << i
		return setter(fields[i], 1<<i, leaf.Node.Type())
	}, func(e *entry) (*Row, error) {
		o := &e.row
		refuse := func(format string, a ...any) error {
			return fmt.Errorf("%w: object %.64q: "+format, append([]any{importer.ErrMalformed, o.Key}, a...)...)
		}
		if o.Key != "" && !strings.HasPrefix(o.Key, r.Prefix) { // as a source selects
			return nil, nil
		}
		if err := importer.CheckKey(o.Key); err != nil {
			return nil, err
		}
		lacks := must &^ e.has
		switch {
		case string(e.bucket) != r.Bucket:
			return nil, refuse("of bucket %q, not %q", e.bucket, r.Bucket)
		case e.has&deleted != 0:
			n.noncurrent.Add(1)
			return nil, nil
		case e.err != nil:
			return nil, e.err
		case lacks != 0:
			return nil, refuse("no %s", fields[bits.TrailingZeros64(lacks)].Name)
		case o.Data.Size < 0:
			return nil, refuse("size %d", o.Data.Size)
		}
		n.kept.Add(1)
		return o, nil
	})
	if err != nil {
		return nil, err
	}
	lacks := ""
	if i := bits.TrailingZeros64(^columns); i < len(fields) {
		lacks = fields[i].Name
	} else if !bucket {
		lacks = "bucket"
	}
	if lacks != "" {
		_ = rd.Close()
		return nil, fmt.Errorf("%s: no %s column", path, lacks)
	}
	return rd, nil
}

// setter sets f, and bit in entry.has, from a column of type t.
func setter(f Field, bit uint64, t parquet.Type) (sorted.Setter[entry], error) {
	var kind sorted.ValueKind
	switch {
	case f.Text != nil:
		kind = sorted.Text
	case f.Flag != nil:
		kind = sorted.Flag
	case f.Time:
		kind = sorted.Time
	default:
		kind = sorted.Int
	}
	num, err := sorted.Int64s(t, kind, false)
	return func(e *entry, v parquet.Value, ar *sorted.Arena) error {
		e.has |= bit
		switch kind {
		case sorted.Text:
			s := ar.Str(v.ByteArray())
			if f.Check != nil && s != "" && e.err == nil {
				if err := f.Check(s); err != nil {
					e.err = fmt.Errorf("%w: %s %.64q: %w", importer.ErrMalformed, f.Name, s, err)
				}
			}
			f.Text(&e.row, s)
		case sorted.Flag:
			f.Flag(&e.row, v.Boolean())
		default:
			n, err := num(v)
			if err != nil && e.err == nil {
				e.err = fmt.Errorf("%s: %w", f.Name, err)
			}
			f.Int(&e.row, n)
		}
		return nil
	}, err
}
