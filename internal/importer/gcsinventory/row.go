// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinventory

import (
	"fmt"
	"math/bits"
	"slices"
	"strings"
	"sync/atomic"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/gcsobject"
	"github.com/varveio/swath/internal/importer/sorted"
)

// entry is a report's row as read: the object, its bucket, which of
// inventory.fields it has a value of, and the first of them out of range.
type entry struct {
	row    Row
	bucket []byte
	has    uint64 // by the field's bit
	err    error
}

// tally counts the rows read of --prefix's names.
type tally struct{ kept, noncurrent atomic.Int64 }

// open opens a file of the report's rows, counted in n, with the names in
// column key: a shard, or one duckdb sorted. A file without a column of a
// field the manifest declares is refused, not read as nulls.
func (im *job) open(path, key string, n *tally) (sorted.File[Object], error) {
	fields := im.inv.fields
	var deleted, must, columns uint64
	var bucket bool
	for i, f := range fields {
		switch {
		case f.Name == gcsobject.TimeDeleted:
			deleted = 1 << i
		case slices.Contains(needed, f.Name):
			must |= 1 << i
		}
	}
	rd, err := sorted.OpenParquet(path, func(leaf parquet.LeafColumn) (sorted.Setter[entry], error) {
		if leaf.Path[0] == "bucket" {
			bucket = true
			_, err := sorted.Int64s(leaf.Node.Type(), sorted.Text, false)
			return func(e *entry, v parquet.Value, _ *sorted.Arena) error { e.bucket = v.ByteArray(); return nil }, err
		}
		i := slices.IndexFunc(fields, func(f gcsobject.Field) bool {
			return leaf.Path[0] == f.Name && f.Name != "name" || leaf.Path[0] == key && f.Name == "name"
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
		if o.Key != "" && !strings.HasPrefix(o.Key, im.opt.Prefix) { // as source selects
			return nil, nil
		}
		if err := importer.CheckKey(o.Key); err != nil {
			return nil, err
		}
		lacks := must &^ e.has
		switch {
		case e.err != nil:
			return nil, e.err
		case string(e.bucket) != im.inv.bucket:
			return nil, refuse("of bucket %q, not the report's, %q", e.bucket, im.inv.bucket)
		case e.has&deleted != 0:
			n.noncurrent.Add(1)
			return nil, nil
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
		return nil, fmt.Errorf("%s: no %s column, which the manifest declares", path, lacks)
	}
	return rd, nil
}

// setter sets f, and bit in entry.has, from a column of type t.
func setter(f gcsobject.Field, bit uint64, t parquet.Type) (sorted.Setter[entry], error) {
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
			f.Text(&e.row, ar.Str(v.ByteArray()))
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
