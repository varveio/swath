// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3metadata

import (
	"fmt"
	"slices"
	"strings"

	"github.com/parquet-go/parquet-go"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader"
)

// Object is a row's payload: one version, or delete marker, of a key. A
// string's "" is null; the Has flags tell a null number, time or flag from
// zero.
type Object struct {
	Sequence          string // sequence_number: a key's rows by recency
	VersionID         string
	DeleteMarker      bool
	IsLatest          bool // set as a key's rows are reduced (reducer)
	Size, Mtime       int64
	HasSize, HasMtime bool
	ETag              string
	StorageClass      string
	ChecksumAlgorithm string

	// The table's own fields, kept as extra columns after the schema's.
	Multipart, HasMultipart bool
	Encryption              string
	BucketKey, HasBucketKey bool
	KMSKey                  string
}

// Row is one row of the table.
type Row = schema.Row[Object]

// entry is a row as read, before check: its bucket, and whether its
// delete marker flag was read (not null).
type entry struct {
	row       Row
	bucket    []byte
	hasMarker bool
}

// setter sets a staged value that is not null.
type setter = sorted.Setter[entry]

// text sets the string field at finds.
func text(at func(*entry) *string) setter {
	return func(e *entry, v parquet.Value, ar *sorted.Arena) error { *at(e) = ar.Str(v.ByteArray()); return nil }
}

// flag sets the boolean fields at finds: the value, and that it is not
// null.
func flag(at func(*entry) (v, has *bool)) setter {
	return func(e *entry, v parquet.Value, _ *sorted.Arena) error {
		b, has := at(e)
		*b, *has = v.Boolean(), true
		return nil
	}
}

// number sets the integer field at finds, and that it is not null.
func number(at func(*entry) (v *int64, has *bool)) setter {
	return func(e *entry, v parquet.Value, _ *sorted.Arena) error {
		n, has := at(e)
		*n, *has = v.Int64(), true
		return nil
	}
}

// column is a column of the table the import reads: its name, its DuckDB
// type, whether a table without it is refused, how the staged files hold it
// (an SQL expression; "" as it is), and how it is set.
type column struct {
	name     string
	typ      string
	required bool
	staged   string
	set      setter
}

// columns are the table's columns the import reads (schema version
// 3.0.0); any other is dropped.
var columns = []column{
	{name: "bucket", typ: "VARCHAR", required: true, set: func(e *entry, v parquet.Value, _ *sorted.Arena) error { e.bucket = v.ByteArray(); return nil }},
	// A null key is staged as an empty one, which check refuses.
	{name: "key", typ: "VARCHAR", required: true, staged: "coalesce(key, '')", set: text(func(e *entry) *string { return &e.row.Key })},
	{name: "sequence_number", typ: "VARCHAR", required: true, set: text(func(e *entry) *string { return &e.row.Data.Sequence })},
	{name: "version_id", typ: "VARCHAR", required: true, set: text(func(e *entry) *string { return &e.row.Data.VersionID })},
	{name: "is_delete_marker", typ: "BOOLEAN", required: true, set: flag(func(e *entry) (*bool, *bool) { return &e.row.Data.DeleteMarker, &e.hasMarker })},
	{name: "size", typ: "BIGINT", required: true, set: number(func(e *entry) (*int64, *bool) { return &e.row.Data.Size, &e.row.Data.HasSize })},
	// Without a zone, in UTC.
	{name: "last_modified_date", typ: "TIMESTAMP", required: true, staged: "epoch_us(last_modified_date)",
		set: number(func(e *entry) (*int64, *bool) { return &e.row.Data.Mtime, &e.row.Data.HasMtime })},
	{name: "e_tag", typ: "VARCHAR", required: true, set: text(func(e *entry) *string { return &e.row.Data.ETag })},
	{name: "storage_class", typ: "VARCHAR", required: true, set: text(func(e *entry) *string { return &e.row.Data.StorageClass })},
	{name: "checksum_algorithm", typ: "VARCHAR", set: text(func(e *entry) *string { return &e.row.Data.ChecksumAlgorithm })},
	{name: "is_multipart", typ: "BOOLEAN", set: flag(func(e *entry) (*bool, *bool) { return &e.row.Data.Multipart, &e.row.Data.HasMultipart })},
	{name: "encryption_status", typ: "VARCHAR", set: text(func(e *entry) *string { return &e.row.Data.Encryption })},
	{name: "is_bucket_key_enabled", typ: "BOOLEAN", set: flag(func(e *entry) (*bool, *bool) { return &e.row.Data.BucketKey, &e.row.Data.HasBucketKey })},
	{name: "kms_key_arn", typ: "VARCHAR", set: text(func(e *entry) *string { return &e.row.Data.KMSKey })},
}

// extraColumns are the extra output columns, in their order after the
// schema's, each with the table's column it is read from.
var extraColumns = []struct {
	from string
	schema.Column[Object]
}{
	{"is_multipart", schema.Column[Object]{Spec: schema.Spec{Name: "is_multipart_uploaded", Type: schema.Bool}, Bool: func(o *Object) (bool, bool) { return o.Multipart, o.HasMultipart }}},
	{"encryption_status", schema.Column[Object]{Spec: schema.Spec{Name: "encryption_status", Type: schema.String}, Str: schema.NonEmpty(func(o *Object) string { return o.Encryption })}},
	{"is_bucket_key_enabled", schema.Column[Object]{Spec: schema.Spec{Name: "is_bucket_key_enabled", Type: schema.Bool}, Bool: func(o *Object) (bool, bool) { return o.BucketKey, o.HasBucketKey }}},
	{"kms_key_arn", schema.Column[Object]{Spec: schema.Spec{Name: "kms_key_arn", Type: schema.String}, Str: schema.NonEmpty(func(o *Object) string { return o.KMSKey })}},
	{"sequence_number", schema.Column[Object]{Spec: schema.Spec{Name: "sequence_number", Type: schema.String}, Str: schema.NonEmpty(func(o *Object) string { return o.Sequence }), Delta: true}},
}

// objectColumns are the s3-objects/v1 columns' accessors, in the spec's
// order; versionColumns the s3-versions/v1 ones.
var (
	objectColumns = []schema.Column[Object]{
		{Int: func(o *Object) (int64, bool) { return o.Size, o.HasSize }},
		{Int: func(o *Object) (int64, bool) { return o.Mtime, o.HasMtime }},
		{Str: schema.NonEmpty(func(o *Object) string { return o.ETag }), Delta: true},
		{Str: schema.NonEmpty(func(o *Object) string { return o.StorageClass })},
		{Str: func(*Object) (string, bool) { return "", false }}, // owner_id: the table has no owner
		{Str: func(*Object) (string, bool) { return "", false }}, // owner_display_name
		{Str: schema.NonEmpty(func(o *Object) string { return o.ChecksumAlgorithm })},
		{Str: func(*Object) (string, bool) { return "", false }}, // checksum_type: not in the table
	}
	versionColumns = append(slices.Clone(objectColumns),
		schema.Column[Object]{Str: schema.NonEmpty(func(o *Object) string { return o.VersionID }), Delta: true},
		schema.Column[Object]{Bool: func(o *Object) (bool, bool) { return o.IsLatest, true }},
		schema.Column[Object]{Bool: func(o *Object) (bool, bool) { return o.DeleteMarker, true }},
	)
)

var (
	objectsSchema  = bind(reader.S3ObjectsV1, objectColumns)
	versionsSchema = bind(reader.S3VersionsV1, versionColumns)
)

func bind(id reader.SchemaID, cols []schema.Column[Object]) schema.Schema[Object] {
	return schema.Bind(id, schema.Schema[Object]{
		Info:    schema.Info{Name: "swath_listing", StorageClass: "storage_class"},
		Columns: cols,
		Bytes:   func(o *Object) int64 { return 24 + payloadHeap(o) },
		Heap:    payloadHeap,
	})
}

func payloadHeap(o *Object) int64 {
	return int64(len(o.Sequence) + len(o.VersionID) + len(o.ETag) + len(o.StorageClass) + len(o.ChecksumAlgorithm) + len(o.Encryption) + len(o.KMSKey))
}

// baseSchema is s3-objects/v1, or s3-versions/v1 with versions.
func baseSchema(versions bool) schema.Schema[Object] {
	if versions {
		return versionsSchema
	}
	return objectsSchema
}

// newSchema is the dataset's schema: baseSchema's columns, then the extra
// columns the table has the columns of, whose names it also returns.
func newSchema(versions bool, has []column) (*schema.Schema[Object], []string) {
	s := baseSchema(versions)
	s.Columns = slices.Clone(s.Columns)
	extra := []string{}
	for _, x := range extraColumns {
		if slices.ContainsFunc(has, func(c column) bool { return c.name == x.from }) {
			s.Columns = append(s.Columns, x.Column)
			extra = append(extra, x.Name)
		}
	}
	return &s, extra
}

// tableColumn is a column a table has: its name and DuckDB type.
type tableColumn struct{ name, typ string }

// match is the columns the import reads of a table's, and the names of
// those it drops. A table without a required column, or with one of
// another type, is refused.
func match(have []tableColumn) (read []column, dropped []string, err error) {
	dropped = []string{}
	for _, h := range have {
		if !slices.ContainsFunc(columns, func(c column) bool { return c.name == h.name }) {
			dropped = append(dropped, h.name)
		}
	}
	for _, c := range columns {
		i := slices.IndexFunc(have, func(h tableColumn) bool { return h.name == c.name })
		switch {
		case i < 0 && c.required:
			return nil, dropped, fmt.Errorf("the table has no %s column: not an S3 Metadata inventory table this version reads", c.name)
		case i < 0:
			continue
		case have[i].typ != c.typ:
			return nil, dropped, fmt.Errorf("the table's %s column is %s, not %s", c.name, have[i].typ, c.typ)
		}
		read = append(read, c)
	}
	return read, dropped, nil
}

// selectSQL is the SELECT the range path sorts: from's rows (every version
// and delete marker: which one is a key's current row is decided once its
// rows are together), each of cols under its own name. prefix keeps whole
// keys; a null key is kept too, for check to refuse.
func selectSQL(from string, cols []column, prefix string) string {
	exprs := make([]string, len(cols))
	for i, c := range cols {
		exprs[i] = importer.Ident(c.name)
		if c.staged != "" {
			exprs[i] = c.staged + " AS " + exprs[i]
		}
	}
	sql := "SELECT " + strings.Join(exprs, ", ") + " FROM " + from
	if prefix != "" {
		sql += " WHERE key IS NULL OR " + importer.UnderPrefix("key", prefix)
	}
	return sql
}

// within sorts a key's rows most recent first: AWS defines a greater
// sequence_number, compared as bytes, as more recent within a key.
const within = "encode(sequence_number) DESC"

// versionID is a row's version ID as check puts it.
const versionID = "coalesce(nullif(version_id, ''), 'null')"

// openStaged reads a file duckdb sorted (selectSQL's columns), each row
// checked (entry.check).
func openStaged(path, bucket string) (sorted.File[Object], error) {
	return sorted.OpenParquet(path, func(leaf parquet.LeafColumn) (setter, error) {
		if i := slices.IndexFunc(columns, func(c column) bool { return c.name == leaf.Path[0] }); i >= 0 {
			return columns[i].set, nil
		}
		return nil, nil
	}, func(e *entry) (*Row, error) { return &e.row, e.check(bucket) })
}

// check refuses a row no import can hold, and puts it as the dataset
// holds it: a delete marker without a size, ETag, storage class or
// checksum (the table gives it an empty object's), a null version ID (an
// object written while the bucket had no versioning) as S3 lists it,
// "null".
func (e *entry) check(bucket string) error {
	if err := importer.CheckKey(e.row.Key); err != nil {
		return err
	}
	o := &e.row.Data
	refuse := func(format string, a ...any) error {
		return fmt.Errorf("%w: key %.64q: "+format, append([]any{importer.ErrMalformed, e.row.Key}, a...)...)
	}
	switch {
	case string(e.bucket) != bucket:
		return refuse("listed in bucket %q, the table is of %q", e.bucket, bucket)
	case o.Sequence == "":
		return refuse("no sequence_number")
	case !e.hasMarker:
		// AWS commits a version it could not describe (it was gone when its
		// event was processed) with every field null: neither an object nor
		// a marker, so what the key holds is not known.
		return refuse("the snapshot does not describe version %q (is_delete_marker is null); a later one may", o.VersionID)
	case o.HasSize && o.Size < 0:
		return refuse("size %d", o.Size)
	}
	if o.VersionID == "" {
		o.VersionID = "null"
	}
	if o.DeleteMarker {
		o.Size, o.HasSize = 0, false
		o.ETag, o.StorageClass, o.ChecksumAlgorithm = "", "", ""
	}
	return nil
}
