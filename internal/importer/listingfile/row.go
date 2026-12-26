// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package listingfile

import (
	"cmp"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync/atomic"
	"unicode"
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
	dropped []string      // those left out
	unnamed []string      // of dropped, those left out for their names (carried)
	text    bool          // the key is a string, not bytes
}

// readColumns sorts out the columns of the files at paths, which must all
// have the same ones: a value of a column is of one type.
func readColumns(paths []string) (c columns, err error) {
	var first []sorted.Column
	for i, path := range paths {
		cols, err := sorted.Columns(path)
		if err != nil {
			return c, err
		}
		if i == 0 {
			first = cols
		}
		for _, col := range slices.Concat(first, cols) {
			if got, want := typeIn(cols, col.Name), typeIn(first, col.Name); got != want {
				return c, fmt.Errorf("%s: column %s is %s, and %s in %s", path, col.Name, got, want, paths[0])
			}
		}
	}
	seen := slices.Clone(coreColumns)
	for _, col := range first {
		if slices.Contains(coreColumns, col.Name) {
			if err := checkCore(col); err != nil {
				return c, fmt.Errorf("%s: column %s: %w", paths[0], col.Name, err)
			}
			if typ, _ := extraType(col.Type); col.Name == "key" {
				c.text = typ == schema.String
			}
			c.read = append(c.read, col.Name)
			continue
		}
		// A second Size beside size, or in its place, is a mistake, and SQL
		// reads the two as one.
		if i := slices.IndexFunc(seen, func(n string) bool { return strings.EqualFold(n, col.Name) }); i >= 0 {
			return c, fmt.Errorf("%s: column %s differs only in case from %s", paths[0], col.Name, seen[i])
		}
		seen = append(seen, col.Name)
		typ, ok := extraType(col.Type)
		if ok && !carried(col.Name) {
			c.unnamed = append(c.unnamed, col.Name)
			ok = false
		}
		if !ok {
			c.dropped = append(c.dropped, col.Name)
			continue
		}
		c.read = append(c.read, col.Name)
		c.extra = append(c.extra, schema.Spec{Name: col.Name, Type: typ})
	}
	if !slices.Contains(c.read, "key") {
		return c, fmt.Errorf("%s: no key column, the path of each entry", paths[0])
	}
	return c, nil
}

// typeIn is the type of the column name among cols, as an error says it.
func typeIn(cols []sorted.Column, name string) string {
	i := slices.IndexFunc(cols, func(c sorted.Column) bool { return c.Name == name })
	switch {
	case i < 0:
		return "missing"
	case cols[i].Type == nil:
		return "nested or repeated"
	}
	return cols[i].Type.String()
}

// carried reports whether an extra column can keep its name: the writer
// takes a name from a struct tag, where a comma ends it and "" and "-" are
// none, SQL is text, and the range path has a bucket_id of its own
// (importer.Duck.Partition), in any case.
func carried(name string) bool {
	return name != "" && name != "-" && utf8.ValidString(name) && !strings.Contains(name, ",") &&
		!strings.ContainsFunc(name, unicode.IsControl) && !strings.EqualFold(name, "bucket_id")
}

// checkCore refuses a column of the schema's that is not one value a row, of
// a type it is read from.
func checkCore(c sorted.Column) error {
	if c.Type == nil {
		return errors.New("nested or repeated, not one value")
	}
	kind := sorted.Text
	switch c.Name {
	case "size":
		kind = sorted.Int
	case "last_modified":
		kind = sorted.Time
	}
	if _, err := sorted.Int64s(c.Type, kind, false); err != nil {
		return err
	}
	if _, ok := extraType(c.Type); kind == sorted.Text && !ok {
		return fmt.Errorf("type %s is not a string", c.Type)
	}
	return nil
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
	err       error // the first value refused, which fails only a row --prefix takes
}

// tally counts the rows kept.
type tally struct{ kept, symlinks, hardlinks atomic.Int64 }

// open opens a file of the listing's rows, counted in n: its own or one
// duckdb sorted.
func (im *job) open(path string, n *tally) (sorted.File[external.Entry], error) {
	return sorted.OpenParquet(path, im.bind, func(e *record) (*external.Row, error) { return im.check(e, n) })
}

// maxValue is the longest value read, but for a key: a batch holds many.
const maxValue = 1 << 20

// bind is how a column's values are set in a row.
func (im *job) bind(leaf parquet.LeafColumn) (sorted.Setter[record], error) {
	at, kind := im.column(leaf.Path[0])
	if at == nil {
		return nil, nil
	}
	name, limit := leaf.Path[0], maxValue
	if name == "key" {
		limit = external.Schema.MaxKeyBytes
	}
	num, err := sorted.Int64s(leaf.Node.Type(), kind, false)
	return func(e *record, v parquet.Value, ar *sorted.Arena) error {
		to := at(e)
		to.Set = true
		var err error
		switch kind {
		case sorted.Text:
			b := v.ByteArray()
			if len(b) > limit {
				err = fmt.Errorf("%w: column %s: %d bytes (the limit is %d): %.64q", importer.ErrMalformed, name, len(b), limit, b)
				b = b[:limit] // all a prefix is compared with
			}
			to.Str = ar.Str(b)
		case sorted.Flag:
			if v.Boolean() {
				to.Int = 1
			}
		default:
			if to.Int, err = num(v); err != nil {
				err = fmt.Errorf("column %s: %w", name, err)
			}
		}
		e.err = cmp.Or(e.err, err)
		return nil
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
	if e.err != nil {
		return nil, e.err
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
	if d.Kind == external.KindHardlink {
		if err := checkPath(d.LinkTarget.Str); err != nil { // it is a key
			return nil, refuse("link_target %.64q: %w", d.LinkTarget.Str, err)
		}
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
