// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package gcsobject is what the imports of Cloud Storage's own records of
// its objects share: an object's row, the fields it is read from, by the
// names Google gives them everywhere, and the dataset's schema of it, a GCS
// listing's columns with the other fields after them.
package gcsobject

import (
	"fmt"
	"slices"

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

func some[T any](v T) opt[T] { return opt[T]{v, true} }

// Object is a row's payload: what a GCS listing gives of a generation, and
// the fields a listing does not give.
type Object struct {
	gcs.Generation

	hasUpdated          bool // Mtime is known: 0 is a time, which a listing takes for none
	contentEncoding     string
	componentCount      opt[int64]
	encryptionType      string
	storageClassChanged opt[int64] // times are UTC epoch microseconds
	customTime          opt[int64]
	eventBasedHold      opt[bool]
	temporaryHold       opt[bool]
	retentionExpires    opt[int64]
}

// Row is an object, live or noncurrent.
type Row = schema.Row[Object]

// Field is a field of an object as Google names it, and how its value, not
// null, is set: by the one of Text, Int and Flag that is not nil.
type Field struct {
	Name string
	Need bool // a row without it is refused
	Time bool // an Int in UTC epoch microseconds
	Text func(r *Row, v string)
	Int  func(r *Row, v int64)
	Flag func(r *Row, v bool)
	// Check, when set, refuses a Text, not empty, the dataset cannot hold.
	Check func(v string) error
	// extra is the dataset's column of it, after the listing schema's; none
	// for a field a listing gives.
	extra schema.Column[Object]
}

// TimeDeleted is the name of the field only a noncurrent generation has.
const TimeDeleted = "timeDeleted"

// Fields are the fields the dataset has a column for.
var Fields = []Field{
	{Name: "name", Need: true, Text: func(r *Row, v string) { r.Key = v }},
	{Name: "generation", Need: true, Int: func(r *Row, v int64) { r.Data.Generation.Generation = v }},
	{Name: "metageneration", Int: func(r *Row, v int64) { r.Data.Metageneration = v }},
	{Name: "size", Need: true, Int: func(r *Row, v int64) { r.Data.Size = v }},
	{Name: "etag", Text: func(r *Row, v string) { r.Data.ETag = v }},
	{Name: "md5Hash", Text: func(r *Row, v string) { r.Data.MD5 = v }}, // base64, as crc32c
	{Name: "crc32c", Text: func(r *Row, v string) { r.Data.CRC32C = v }},
	{Name: "storageClass", Text: func(r *Row, v string) { r.Data.StorageClass = v }},
	{Name: "contentType", Text: func(r *Row, v string) { r.Data.ContentType = v }},
	{Name: "timeCreated", Time: true, Int: func(r *Row, v int64) { r.Data.TimeCreated = v }},
	{Name: "updated", Need: true, Time: true, Int: func(r *Row, v int64) { r.Data.Mtime, r.Data.hasUpdated = v, true }},
	{Name: TimeDeleted, Time: true, Int: func(r *Row, v int64) { r.Data.TimeDeleted = v }},
	{Name: "contentEncoding", Text: func(r *Row, v string) { r.Data.contentEncoding = v },
		extra: text("content_encoding", func(o *Object) string { return o.contentEncoding })},
	{Name: "componentCount", Int: func(r *Row, v int64) { r.Data.componentCount = some(v) },
		extra: number("component_count", schema.Int64, func(o *Object) opt[int64] { return o.componentCount })},
	{Name: "encryptionType", Text: func(r *Row, v string) { r.Data.encryptionType = v },
		extra: text("encryption_type", func(o *Object) string { return o.encryptionType })},
	{Name: "timeStorageClassUpdated", Time: true, Int: func(r *Row, v int64) { r.Data.storageClassChanged = some(v) },
		extra: number("storage_class_changed_at", schema.TimestampMicros, func(o *Object) opt[int64] { return o.storageClassChanged })},
	{Name: "customTime", Time: true, Int: func(r *Row, v int64) { r.Data.customTime = some(v) },
		extra: number("custom_time", schema.TimestampMicros, func(o *Object) opt[int64] { return o.customTime })},
	{Name: "eventBasedHold", Flag: func(r *Row, v bool) { r.Data.eventBasedHold = some(v) },
		extra: flag("event_based_hold", func(o *Object) opt[bool] { return o.eventBasedHold })},
	{Name: "temporaryHold", Flag: func(r *Row, v bool) { r.Data.temporaryHold = some(v) },
		extra: flag("temporary_hold", func(o *Object) opt[bool] { return o.temporaryHold })},
	{Name: "retentionExpirationTime", Time: true, Int: func(r *Row, v int64) { r.Data.retentionExpires = some(v) },
		extra: number("retention_expiration_time", schema.TimestampMicros, func(o *Object) opt[int64] { return o.retentionExpires })},
}

func text(name string, get func(*Object) string) schema.Column[Object] {
	return schema.Column[Object]{Spec: schema.Spec{Name: name, Type: schema.String}, Str: schema.NonEmpty(get)}
}

func number(name string, typ schema.Type, get func(*Object) opt[int64]) schema.Column[Object] {
	return schema.Column[Object]{Spec: schema.Spec{Name: name, Type: typ}, Int: func(o *Object) (int64, bool) { return get(o).get() }}
}

func flag(name string, get func(*Object) opt[bool]) schema.Column[Object] {
	return schema.Column[Object]{Spec: schema.Spec{Name: name, Type: schema.Bool}, Bool: func(o *Object) (bool, bool) { return get(o).get() }}
}

// NewSchema is the schema of a dataset read from fields: the live objects,
// or with versions every generation, as a listing has them, then the
// fields' extra columns, whose names it also returns.
func NewSchema(versions bool, fields []Field) (s *schema.Schema[Object], extra []string) {
	if versions {
		s = bind(reader.GCSGenerationsV1, gcs.GenerationSchema.Info,
			schema.Lift(gcs.GenerationSchema.Columns, func(o *Object) *gcs.Generation { return &o.Generation }))
	} else {
		s = bind(reader.GCSObjectsV1, gcs.Schema.Info,
			schema.Lift(gcs.Schema.Columns, func(o *Object) *gcs.Object { return &o.Generation.Object }))
	}
	i := slices.IndexFunc(s.Columns, func(c schema.Column[Object]) bool { return c.Name == "last_modified" })
	s.Columns[i].Int = func(o *Object) (int64, bool) { return o.Mtime, o.hasUpdated }
	extra = []string{}
	for _, f := range fields {
		if f.extra.Name != "" {
			s.Columns = append(s.Columns, f.extra)
			extra = append(extra, f.extra.Name)
		}
	}
	return s, extra
}

// bind is the listing's schema id over Object, its columns read as the
// listing reads them.
func bind(id reader.SchemaID, info schema.Info, cols []schema.Column[Object]) *schema.Schema[Object] {
	s := schema.Bind(id, schema.Schema[Object]{
		Info:    schema.Info{Name: info.Name, StorageClass: info.StorageClass},
		Columns: cols,
		// The generation's, the extra strings, four integers and two booleans.
		Bytes: func(o *Object) int64 {
			return gcs.GenerationSchema.Bytes(&o.Generation) + int64(len(o.contentEncoding)+len(o.encryptionType)) + 34
		},
		Heap: func(o *Object) int64 {
			return gcs.GenerationSchema.Heap(&o.Generation) + int64(len(o.contentEncoding)+len(o.encryptionType))
		},
	})
	return &s
}

// Checked hands on the batches as they come, having checked they are in the
// dataset's order: names ascending, one live object each, or with
// noncurrent generations a name's rows by generation, the live one last. It
// repairs nothing: rows that are not in order are not what was asked for.
func Checked(emit func([]Row) error) sorted.Order[Object] {
	c := &checker{emit: emit}
	return sorted.Order[Object]{Add: c.add, Flush: func() error { return nil }}
}

type checker struct {
	emit func([]Row) error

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
	}
	if len(rows) == 0 {
		return nil
	}
	return c.emit(rows)
}
