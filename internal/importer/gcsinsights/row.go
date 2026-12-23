// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcsinsights

import (
	"context"
	"encoding/base64"
	"encoding/binary"
	"encoding/hex"
	"fmt"
	"io"
	"slices"
	"strconv"

	bigquery "google.golang.org/api/bigquery/v2"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source/gcs"
	"github.com/varveio/swath/reader"
)

// opt is a value the dataset can lack, where zero is one it can have.
type opt[T any] struct {
	v   T
	has bool
}

func (o opt[T]) get() (T, bool) { return o.v, o.has }

// Object is a row's payload: what a GCS listing gives of a generation, and
// the dataset's own fields.
type Object struct {
	gcs.Generation

	ContentEncoding     string
	ComponentCount      opt[int64]
	EncryptionType      string
	StorageClassChanged opt[int64] // times are UTC epoch microseconds
	CustomTime          opt[int64]
	EventBasedHold      opt[bool]
	TemporaryHold       opt[bool]
	RetentionExpires    opt[int64]
}

// Row is one row of the objects view.
type Row = schema.Row[Object]

// entry is a row as read: its bucket is checked, not kept.
type entry struct {
	row    Row
	bucket string
}

// column is a column of the objects view the import selects, and how its
// value, not null, is set.
type column struct {
	name string
	// need: a null is refused.
	need bool
	// versions: selected with --all-versions only, null otherwise.
	versions bool
	set      func(e *entry, v string) error
}

func text(at func(*entry) *string) func(*entry, string) error {
	return func(e *entry, v string) error { *at(e) = v; return nil }
}

func number(at func(*entry) *int64) func(*entry, string) error {
	return func(e *entry, v string) (err error) { *at(e), err = strconv.ParseInt(v, 10, 64); return err }
}

func optNumber(at func(*entry) *opt[int64]) func(*entry, string) error {
	return func(e *entry, v string) error {
		n, err := strconv.ParseInt(v, 10, 64)
		*at(e) = opt[int64]{n, true}
		return err
	}
}

func optFlag(at func(*entry) *opt[bool]) func(*entry, string) error {
	return func(e *entry, v string) error {
		b, err := strconv.ParseBool(v)
		*at(e) = opt[bool]{b, true}
		return err
	}
}

// columns are the columns selected. A query is billed by the columns it
// reads, so each costs money: none is here that the dataset does not keep
// or the import does not check.
var columns = []column{
	{name: "bucket", need: true, set: text(func(e *entry) *string { return &e.bucket })},
	{name: "name", need: true, set: text(func(e *entry) *string { return &e.row.Key })},
	{name: "generation", need: true, set: number(func(e *entry) *int64 { return &e.row.Data.Generation.Generation })},
	{name: "metageneration", set: number(func(e *entry) *int64 { return &e.row.Data.Metageneration })},
	{name: "size", need: true, set: number(func(e *entry) *int64 { return &e.row.Data.Size })},
	{name: "etag", set: text(func(e *entry) *string { return &e.row.Data.ETag })},
	{name: "md5Hash", set: func(e *entry, v string) (err error) { e.row.Data.MD5, err = md5Listed(v); return err }},
	{name: "crc32c", set: func(e *entry, v string) (err error) { e.row.Data.CRC32C, err = crc32cListed(v); return err }},
	{name: "storageClass", set: text(func(e *entry) *string { return &e.row.Data.StorageClass })},
	{name: "contentType", set: text(func(e *entry) *string { return &e.row.Data.ContentType })},
	{name: "timeCreated", set: number(func(e *entry) *int64 { return &e.row.Data.TimeCreated })},
	{name: "updated", set: number(func(e *entry) *int64 { return &e.row.Data.Mtime })},
	{name: "timeDeleted", versions: true, set: number(func(e *entry) *int64 { return &e.row.Data.TimeDeleted })},
	{name: "contentEncoding", set: text(func(e *entry) *string { return &e.row.Data.ContentEncoding })},
	{name: "componentCount", set: optNumber(func(e *entry) *opt[int64] { return &e.row.Data.ComponentCount })},
	{name: "encryptionType", set: text(func(e *entry) *string { return &e.row.Data.EncryptionType })},
	{name: "timeStorageClassUpdated", set: optNumber(func(e *entry) *opt[int64] { return &e.row.Data.StorageClassChanged })},
	{name: "customTime", set: optNumber(func(e *entry) *opt[int64] { return &e.row.Data.CustomTime })},
	{name: "eventBasedHold", set: optFlag(func(e *entry) *opt[bool] { return &e.row.Data.EventBasedHold })},
	{name: "temporaryHold", set: optFlag(func(e *entry) *opt[bool] { return &e.row.Data.TemporaryHold })},
	{name: "retentionExpirationTime", set: optNumber(func(e *entry) *opt[int64] { return &e.row.Data.RetentionExpires })},
}

// dropped are the view's columns the dataset has no column for; they are
// not read. metadata, contexts and securityInsights are most of the view's
// bytes.
var dropped = []string{"contentDisposition", "contentLanguage", "contexts", "hardDeleteTime", "location", "mediaLink", "metadata",
	"project", "ref", "retainUntilTime", "retainUntilTimeLockStatus", "retentionExpirationTimeSource", "securityInsights", "selfLink"}

// selected are the columns an import selects.
func selected(versions bool) []column {
	return slices.DeleteFunc(slices.Clone(columns), func(c column) bool { return c.versions && !versions })
}

func names(cols []column) []string {
	out := make([]string, len(cols))
	for i, c := range cols {
		out[i] = c.name
	}
	return out
}

// md5Listed is an MD5 as the JSON API lists it, base64, of the view's
// hexadecimal.
func md5Listed(v string) (string, error) {
	b, err := hex.DecodeString(v)
	if err == nil && len(b) != 16 {
		err = fmt.Errorf("%d bytes, not 16", len(b))
	}
	return base64.StdEncoding.EncodeToString(b), err
}

// crc32cListed is a CRC32C as the JSON API lists it, the base64 of its four
// bytes, most significant first, of the view's integer.
func crc32cListed(v string) (string, error) {
	n, err := strconv.ParseUint(v, 10, 32)
	if err != nil {
		return "", err
	}
	return base64.StdEncoding.EncodeToString(binary.BigEndian.AppendUint32(nil, uint32(n))), nil
}

// extraColumns are the dataset's columns after the listing schema's: the
// view's fields a listing does not give.
var extraColumns = []schema.Column[Object]{
	{Spec: schema.Spec{Name: "content_encoding", Type: schema.String}, Str: schema.NonEmpty(func(o *Object) string { return o.ContentEncoding })},
	{Spec: schema.Spec{Name: "component_count", Type: schema.Int64}, Int: func(o *Object) (int64, bool) { return o.ComponentCount.get() }},
	{Spec: schema.Spec{Name: "encryption_type", Type: schema.String}, Str: schema.NonEmpty(func(o *Object) string { return o.EncryptionType })},
	{Spec: schema.Spec{Name: "storage_class_changed_at", Type: schema.TimestampMicros}, Int: func(o *Object) (int64, bool) { return o.StorageClassChanged.get() }},
	{Spec: schema.Spec{Name: "custom_time", Type: schema.TimestampMicros}, Int: func(o *Object) (int64, bool) { return o.CustomTime.get() }},
	{Spec: schema.Spec{Name: "event_based_hold", Type: schema.Bool}, Bool: func(o *Object) (bool, bool) { return o.EventBasedHold.get() }},
	{Spec: schema.Spec{Name: "temporary_hold", Type: schema.Bool}, Bool: func(o *Object) (bool, bool) { return o.TemporaryHold.get() }},
	{Spec: schema.Spec{Name: "retention_expiration_time", Type: schema.TimestampMicros}, Int: func(o *Object) (int64, bool) { return o.RetentionExpires.get() }},
}

var (
	objectsSchema = bind(reader.GCSObjectsV1, gcs.Schema.Info,
		schema.Lift(gcs.Schema.Columns, func(o *Object) *gcs.Object { return &o.Generation.Object }))
	generationsSchema = bind(reader.GCSGenerationsV1, gcs.GenerationSchema.Info,
		schema.Lift(gcs.GenerationSchema.Columns, func(o *Object) *gcs.Generation { return &o.Generation }))
)

// bind is the listing's schema id over Object, its columns read as the
// listing reads them, then the extra ones.
func bind(id reader.SchemaID, info schema.Info, cols []schema.Column[Object]) *schema.Schema[Object] {
	heap := func(o *Object) int64 {
		return gcs.GenerationSchema.Heap(&o.Generation) + int64(len(o.ContentEncoding)+len(o.EncryptionType))
	}
	s := schema.Bind(id, schema.Schema[Object]{
		Info:    schema.Info{Name: info.Name, StorageClass: info.StorageClass},
		Columns: cols,
		// The generation's, the extra strings, four integers and two booleans.
		Bytes: func(o *Object) int64 {
			return gcs.GenerationSchema.Bytes(&o.Generation) + int64(len(o.ContentEncoding)+len(o.EncryptionType)) + 34
		},
		Heap: heap,
	})
	s.Columns = append(s.Columns, extraColumns...)
	return &s
}

// parse is a row of cols, of bucket, checked: one no dataset can hold is
// refused (importer.ErrMalformed).
func parse(r *bigquery.TableRow, cols []column, bucket string) (Row, error) {
	vals, err := cells(r, len(cols))
	if err != nil {
		return Row{}, err
	}
	var e entry
	refuse := func(format string, a ...any) (Row, error) {
		return Row{}, fmt.Errorf("%w: object %.64q: "+format, append([]any{importer.ErrMalformed, e.row.Key}, a...)...)
	}
	for i, c := range cols {
		if vals[i] == "" {
			if c.need {
				return refuse("no %s", c.name)
			}
			continue
		}
		if err := c.set(&e, vals[i]); err != nil {
			return refuse("%s %.64q: %w", c.name, vals[i], err)
		}
	}
	if err := importer.CheckKey(e.row.Key); err != nil {
		return Row{}, err
	}
	switch o := &e.row.Data; {
	case e.bucket != bucket:
		return refuse("of bucket %q, not %q", e.bucket, bucket)
	case o.Size < 0:
		return refuse("size %d", o.Size)
	}
	return e.row, nil
}

// pages reads a result's rows as an importer/sorted Reader.
type pages struct {
	ctx    context.Context
	res    *result
	cols   []column
	bucket string
	rows   []*bigquery.TableRow
}

func (p *pages) Read() ([]Row, error) {
	if len(p.rows) == 0 {
		rows, err := p.res.page(p.ctx)
		if err != nil {
			return nil, err
		}
		if rows == nil {
			return nil, io.EOF
		}
		p.rows = rows
	}
	n := min(len(p.rows), sorted.BatchRows)
	out := make([]Row, n)
	for i, r := range p.rows[:n] {
		var err error
		if out[i], err = parse(r, p.cols, p.bucket); err != nil {
			return nil, err
		}
	}
	p.rows = p.rows[n:]
	return out, nil
}

func (p *pages) Close() error { return nil }

// checker hands on the rows as they come, having checked they are in the
// dataset's order: names ascending, one row each, or with versions a
// name's rows by generation, the live one last. It repairs nothing: rows
// that are not in order are not what the query asked for.
type checker struct {
	emit func([]Row) error
	n    *int64 // rows emitted

	out     sorted.Batch[Object]
	started bool
	key     string
	gen     int64
	live    bool
}

func (c *checker) add(rows []Row) error {
	for i := range rows {
		r := &rows[i]
		live := r.Data.TimeDeleted == 0
		if c.started && r.Key <= c.key {
			gen := r.Data.Generation.Generation
			switch {
			case r.Key < c.key:
				return fmt.Errorf("%w: %w", importer.ErrMalformed, &importer.OrderError{Prev: c.key, Key: r.Key})
			case c.live && live:
				return fmt.Errorf("%w: object %.64q has two live generations, %d and %d", importer.ErrMalformed, r.Key, c.gen, gen)
			case gen <= c.gen:
				return fmt.Errorf("%w: object %.64q: generation %d after %d", importer.ErrMalformed, r.Key, gen, c.gen)
			case c.live:
				return fmt.Errorf("%w: object %.64q: generation %d is noncurrent, and newer than the live one, %d", importer.ErrMalformed, r.Key, gen, c.gen)
			}
		}
		c.started, c.key, c.gen, c.live = true, r.Key, r.Data.Generation.Generation, live
		*c.n++
		if err := c.out.Push(*r, c.emit); err != nil {
			return err
		}
	}
	return nil
}

func (c *checker) flush() error { return c.out.Flush(c.emit) }
