// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package listingfile

import (
	"errors"
	"fmt"
	"slices"
	"strings"
	"unicode/utf8"

	"github.com/parquet-go/parquet-go"
	"github.com/parquet-go/parquet-go/deprecated"
	"github.com/parquet-go/parquet-go/format"

	"github.com/varveio/swath/internal/external"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/schema"
)

// columns are how a listing's columns are taken.
type columns struct {
	read    []string      // those read, the schema's and the extra ones
	extra   []schema.Spec // in the file's order
	dropped []string      // of a type a dataset does not hold
}

// readColumns sorts out the columns of the file at path.
func readColumns(path string) (c columns, err error) {
	all, err := sorted.Columns(path)
	if err != nil {
		return c, err
	}
	for _, col := range all {
		if slices.Contains(coreColumns, col.Name) {
			c.read = append(c.read, col.Name)
			continue
		}
		// A second Size beside size, or in its place, is a mistake, and SQL
		// reads the two as one.
		if i := slices.IndexFunc(append(slices.Clone(coreColumns), c.read...), func(n string) bool { return strings.EqualFold(n, col.Name) }); i >= 0 {
			return c, fmt.Errorf("%s: column %s differs only in case from %s", path, col.Name, append(slices.Clone(coreColumns), c.read...)[i])
		}
		typ, ok := schema.Type(0), false
		if col.Leaf != nil {
			typ, ok = extraType(col.Leaf.Node.Type())
		}
		if !ok {
			c.dropped = append(c.dropped, col.Name)
			continue
		}
		c.read = append(c.read, col.Name)
		c.extra = append(c.extra, schema.Spec{Name: col.Name, Type: typ})
	}
	if !slices.Contains(c.read, "key") {
		return c, fmt.Errorf("%s: no key column, the path of each entry", path)
	}
	return c, nil
}

// valueKinds are how the values of an extra column of each type are read.
var valueKinds = map[schema.Type]sorted.ValueKind{schema.String: sorted.Text, schema.Binary: sorted.Text, schema.Int64: sorted.Int,
	schema.TimestampMicros: sorted.Time, schema.Bool: sorted.Flag}

// extraType is the type an extra column of Parquet type t has in the
// dataset, false when a dataset has none for it (a float, a decimal, a date).
func extraType(t parquet.Type) (schema.Type, bool) {
	if t.Kind() == parquet.ByteArray {
		if lt := t.LogicalType(); lt != nil && lt.Value != nil {
			switch lt.Value.(type) {
			case *format.StringType, *format.EnumType, *format.JsonType:
				return schema.String, true
			}
			return schema.String, false
		}
		ct := t.ConvertedType() // all an older writer gives
		if ct == nil {
			return schema.Binary, true
		}
		return schema.String, *ct == deprecated.UTF8 || *ct == deprecated.Enum || *ct == deprecated.Json
	}
	for typ, kind := range valueKinds {
		if kind == sorted.Text {
			continue
		}
		if _, err := sorted.Int64s(t, kind, false); err == nil {
			return typ, true
		}
	}
	return schema.String, false
}

// open opens a file of the listing's rows, its own or one duckdb sorted.
func (im *job) open(path string) (sorted.File[external.Entry], error) {
	return sorted.OpenParquet(path, im.bind, im.check)
}

// bind is how a column's values are set in a row.
func (im *job) bind(leaf parquet.LeafColumn) (sorted.Setter[external.Row], error) {
	name, t := leaf.Path[0], leaf.Node.Type()
	set := func(kind sorted.ValueKind, at func(*external.Row) *external.Value) (sorted.Setter[external.Row], error) {
		num, err := sorted.Int64s(t, kind, false)
		return func(r *external.Row, v parquet.Value, ar *sorted.Arena) (err error) {
			to := at(r)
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
					err = fmt.Errorf("column %s: %w", name, err)
				}
			}
			return err
		}, err
	}
	switch name {
	case "key":
		_, err := sorted.Int64s(t, sorted.Text, false)
		return func(r *external.Row, v parquet.Value, ar *sorted.Arena) error {
			r.Key = ar.Str(v.ByteArray())
			return nil
		}, err
	case "size":
		return set(sorted.Int, func(r *external.Row) *external.Value { return &r.Data.Size })
	case "last_modified":
		return set(sorted.Time, func(r *external.Row) *external.Value { return &r.Data.Modified })
	case "kind":
		_, err := sorted.Int64s(t, sorted.Text, false)
		return func(r *external.Row, v parquet.Value, ar *sorted.Arena) error {
			b := v.ByteArray()
			i := slices.IndexFunc(external.Kinds, func(k string) bool { return k == string(b) })
			if i < 0 {
				return fmt.Errorf("%w: kind %.64q: want one of %s", importer.ErrMalformed, b, strings.Join(external.Kinds, ", "))
			}
			r.Data.Kind = external.Kinds[i]
			return nil
		}, err
	case "link_target":
		return set(sorted.Text, func(r *external.Row) *external.Value { return &r.Data.LinkTarget })
	}
	i := slices.IndexFunc(im.cols.extra, func(c schema.Spec) bool { return c.Name == name })
	if i < 0 {
		return nil, nil
	}
	extra, err := set(valueKinds[im.cols.extra[i].Type], func(r *external.Row) *external.Value {
		if r.Data.Extra == nil {
			r.Data.Extra = make([]external.Value, len(im.cols.extra))
		}
		return &r.Data.Extra[i]
	})
	if err != nil || im.cols.extra[i].Type != schema.String {
		return extra, err
	}
	return func(r *external.Row, v parquet.Value, ar *sorted.Arena) error {
		if !utf8.Valid(v.ByteArray()) {
			return fmt.Errorf("%w: column %s is not UTF-8", importer.ErrMalformed, name)
		}
		return extra(r, v, ar)
	}, nil
}

// check is a row of the dataset, nil when --prefix leaves it out.
func (im *job) check(r *external.Row) (*external.Row, error) {
	if r.Key != "" && !strings.HasPrefix(r.Key, im.opt.Prefix) { // as source selects
		return nil, nil
	}
	if err := checkPath(r.Key); err != nil {
		return nil, fmt.Errorf("%w: key %.64q: %w", importer.ErrMalformed, r.Key, err)
	}
	e := &r.Data
	slash := strings.HasSuffix(r.Key, "/")
	if e.Kind == "" {
		if e.Kind = external.KindFile; slash {
			e.Kind = external.KindDir
		}
	}
	link := e.Kind == external.KindSymlink || e.Kind == external.KindHardlink
	refuse := func(reason string) error {
		return fmt.Errorf("%w: %s %.64q: %s", importer.ErrMalformed, e.Kind, r.Key, reason)
	}
	switch {
	case slash != (e.Kind == external.KindDir):
		return nil, refuse("a directory's key, and no other, ends in /")
	case e.Size.Int < 0:
		return nil, refuse(fmt.Sprintf("size %d", e.Size.Int))
	case link && e.LinkTarget.Str == "":
		return nil, refuse("no link_target")
	case !link && e.LinkTarget.Set:
		return nil, refuse("has a link_target")
	}
	if e.Kind == external.KindHardlink {
		e.Size = external.Value{Set: true} // its bytes are its target's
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
