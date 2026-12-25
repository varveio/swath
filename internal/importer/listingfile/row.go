// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package listingfile

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"unicode/utf8"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"

	"github.com/varveio/swath/internal/external"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader"
)

// coreColumns are the schema's columns, the key first.
var coreColumns = func() []string {
	spec, _ := reader.Schema(reader.ExternalV1)
	return slices.Concat([]string{spec.Key.Name}, spec.ColumnNames())
}()

// extraTypes are the types an extra column has: as docs/format/schemas.md
// names each, and how its values are read.
var extraTypes = map[schema.Type]struct {
	name string
	kind sorted.ValueKind
}{
	schema.String:          {"string", sorted.Text},
	schema.Binary:          {"binary", sorted.Text},
	schema.Int64:           {"int64", sorted.Int},
	schema.TimestampMicros: {"timestamp", sorted.Time},
	schema.Bool:            {"bool", sorted.Flag},
}

// columns are how a listing's columns are taken.
type columns struct {
	read    []string      // those read, the schema's and the extra ones
	extra   []schema.Spec // in the file's order
	dropped []string      // of a type a dataset does not hold
}

// readColumns sorts out the columns of the files at paths, which must all
// have the same ones: a value of a column is of one type.
func readColumns(paths []string) (c columns, err error) {
	var first []sorted.Column
	var names []string // in any of them
	for i, path := range paths {
		cols, err := sorted.Columns(path)
		if err != nil {
			return c, err
		}
		if i == 0 {
			first = cols
		}
		for _, col := range cols {
			if !slices.Contains(names, col.Name) {
				names = append(names, col.Name)
			}
		}
	}
	if err := sorted.SameColumns(paths, names); err != nil {
		return c, err
	}
	seen := slices.Clone(coreColumns)
	for _, col := range first {
		if slices.Contains(coreColumns, col.Name) {
			c.read = append(c.read, col.Name)
			continue
		}
		// A second Size beside size, or in its place, is a mistake, and SQL
		// reads the two as one.
		if i := slices.IndexFunc(seen, func(n string) bool { return strings.EqualFold(n, col.Name) }); i >= 0 {
			return c, fmt.Errorf("%s: column %s differs only in case from %s", paths[0], col.Name, seen[i])
		}
		seen = append(seen, col.Name)
		if typ, ok := extraType(col.Type); ok {
			c.read = append(c.read, col.Name)
			c.extra = append(c.extra, schema.Spec{Name: col.Name, Type: typ})
		} else {
			c.dropped = append(c.dropped, col.Name)
		}
	}
	if !slices.Contains(c.read, "key") {
		return c, fmt.Errorf("%s: no key column, the path of each entry", paths[0])
	}
	return c, nil
}

// extraType is the type an extra column of Parquet type t (nil: nested) has
// in the dataset, false when a dataset has none for it (a float, a decimal).
func extraType(t parquet.Type) (schema.Type, bool) {
	if t == nil {
		return 0, false
	}
	if t.Kind() == parquet.ByteArray {
		if lt := t.LogicalType(); lt != nil && lt.Value != nil {
			switch lt.Value.(type) {
			case *format.StringType, *format.EnumType, *format.JsonType:
				return schema.String, true
			}
			return 0, false
		}
		ct := t.ConvertedType() // all an older writer gives
		if ct == nil {
			return schema.Binary, true
		}
		return schema.String, *ct == deprecated.UTF8 || *ct == deprecated.Enum || *ct == deprecated.Json
	}
	for _, typ := range []schema.Type{schema.Int64, schema.TimestampMicros, schema.Bool} {
		if _, err := sorted.Int64s(t, extraTypes[typ].kind, false); err == nil {
			return typ, true
		}
	}
	return 0, false
}

// record is a row as read: check makes its key and kind the row's.
type record struct {
	external.Row
	key, kind external.Value
}

// tally counts the rows kept.
type tally struct{ kept, symlinks, hardlinks atomic.Int64 }

// open opens a file of the listing's rows, counted in n: its own or one
// duckdb sorted.
func (im *job) open(path string, n *tally) (sorted.File[external.Entry], error) {
	return sorted.OpenParquet(path, im.bind, func(e *record) (*external.Row, error) { return im.check(e, n) })
}

// bind is how a column's values are set in a row.
func (im *job) bind(leaf parquet.LeafColumn) (sorted.Setter[record], error) {
	at, kind := im.column(leaf.Path[0])
	if at == nil {
		return nil, nil
	}
	num, err := sorted.Int64s(leaf.Node.Type(), kind, false)
	return func(e *record, v parquet.Value, ar *sorted.Arena) (err error) {
		to := at(e)
		to.Set = true
		switch kind {
		case sorted.Text:
			to.Str = ar.Str(v.ByteArray())
		case sorted.Flag:
			if v.Boolean() {
				to.Int = 1
			}
		default:
			if to.Int, err = num(v); err != nil {
				err = fmt.Errorf("column %s: %w", leaf.Path[0], err)
			}
		}
		return err
	}, err
}

// column is where a row has the value of a column, and what its values are;
// nil for one that is not read.
func (im *job) column(name string) (at func(*record) *external.Value, kind sorted.ValueKind) {
	switch name {
	case "key":
		return func(e *record) *external.Value { return &e.key }, sorted.Text
	case "size":
		return func(e *record) *external.Value { return &e.Data.Size }, sorted.Int
	case "last_modified":
		return func(e *record) *external.Value { return &e.Data.Modified }, sorted.Time
	case "kind":
		return func(e *record) *external.Value { return &e.kind }, sorted.Text
	case "link_target":
		return func(e *record) *external.Value { return &e.Data.LinkTarget }, sorted.Text
	}
	i := slices.IndexFunc(im.cols.extra, func(c schema.Spec) bool { return c.Name == name })
	if i < 0 {
		return nil, 0
	}
	return func(e *record) *external.Value {
		if e.Data.Extra == nil {
			e.Data.Extra = make([]external.Value, len(im.cols.extra))
		}
		return &e.Data.Extra[i]
	}, extraTypes[im.cols.extra[i].Type].kind
}

// check is the dataset's row of one as read, nil when --prefix leaves it out.
func (im *job) check(e *record, n *tally) (*external.Row, error) {
	r, d := &e.Row, &e.Row.Data
	if r.Key = e.key.Str; r.Key != "" && !strings.HasPrefix(r.Key, im.opt.Prefix) { // as source selects
		return nil, nil
	}
	refuse := func(format string, a ...any) error {
		return fmt.Errorf("%w: key %.64q: "+format, append([]any{importer.ErrMalformed, r.Key}, a...)...)
	}
	if err := checkPath(r.Key); err != nil {
		return nil, refuse("%w", err)
	}
	slash := strings.HasSuffix(r.Key, "/")
	switch i := slices.Index(external.Kinds, e.kind.Str); {
	case i >= 0:
		d.Kind = external.Kinds[i]
	case e.kind.Set:
		return nil, refuse("kind %.64q: want one of %s", e.kind.Str, strings.Join(external.Kinds, ", "))
	case slash:
		d.Kind = external.KindDir
	default:
		d.Kind = external.KindFile
	}
	link := d.Kind == external.KindSymlink || d.Kind == external.KindHardlink
	switch {
	case slash != (d.Kind == external.KindDir):
		return nil, refuse("a %s: a directory's key, and no other, ends in /", d.Kind)
	case d.Size.Int < 0:
		return nil, refuse("size %d", d.Size.Int)
	case link && d.LinkTarget.Str == "":
		return nil, refuse("a %s with no link_target", d.Kind)
	case !link && d.LinkTarget.Set:
		return nil, refuse("a %s has a link_target", d.Kind)
	}
	for i := range d.Extra {
		if c := im.cols.extra[i]; c.Type == schema.String && !utf8.ValidString(d.Extra[i].Str) {
			return nil, refuse("column %s is not UTF-8", c.Name)
		}
	}
	n.kept.Add(1)
	switch d.Kind {
	case external.KindSymlink:
		n.symlinks.Add(1)
	case external.KindHardlink:
		n.hardlinks.Add(1)
		d.Size = external.Value{Set: true} // its bytes are its target's
	}
	return r, nil
}

// checkPath refuses a key that is no path below a root: every reader of a
// tree's keys splits them at each "/".
func checkPath(k string) error {
	switch {
	case k == "":
		return errors.New("empty")
	case !utf8.ValidString(k):
		return errors.New("not UTF-8")
	case strings.IndexByte(k, 0) >= 0:
		return errors.New("holds a NUL byte")
	}
	for name := range strings.SplitSeq(strings.TrimSuffix(k, "/"), "/") {
		if name == "" || name == "." || name == ".." {
			return fmt.Errorf("a name in it is %q", name)
		}
	}
	return nil
}
