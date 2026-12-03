// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"cmp"
	"slices"
	"strings"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader"
)

// Object is an imported row's payload: one S3 Inventory entry, a current
// object or, with all versions, a version or a delete marker. A string's
// "" is null; the Has flags tell a null number, time or flag from zero.
type Object struct {
	Size, Mtime       int64
	HasSize, HasMtime bool
	ETag              string // one pair of surrounding quotes stripped
	StorageClass      string
	ChecksumAlgorithm string
	VersionID         string // verbatim: "null" is a real ID
	IsLatest          bool
	DeleteMarker      bool

	// The inventory's own fields, kept as extra columns after the
	// schema's when the inventory has them (extras).
	Multipart, HasMultipart     bool
	RetainUntil                 int64
	HasRetainUntil              bool
	TieringRefDate              int64
	HasTieringRefDate           bool
	Replication, Encryption     string
	LockMode, LegalHold         string
	TieringTier, BucketKeyState string
}

// Row is one imported entry.
type Row = schema.Row[Object]

// The inventory's fields, by the canonical (snake_case) names S3 Inventory
// gives them in Parquet and ORC; CSV spells them in CamelCase (fieldOf).
const (
	fBucket = iota
	fKey
	fVersionID
	fIsLatest
	fIsDeleteMarker
	fSize
	fLastModified
	fETag
	fStorageClass
	fMultipart
	fReplication
	fEncryption
	fRetainUntil
	fLockMode
	fLegalHold
	fTiering
	fBucketKey
	fChecksumAlgorithm
	fTieringRefDate
	nFields
)

// fieldKind is how a field's value is read.
type fieldKind uint8

const (
	kindString fieldKind = iota
	kindInt
	kindTime
	kindBool
)

// fieldSpec is an inventory field: its canonical input name, the names a
// file may give it (compacted: lowercase without '_' or ' '), its kind,
// and for an extra its output column's name.
type fieldSpec struct {
	name    string
	aliases []string
	kind    fieldKind
	extra   string // the output column of an extra; "" for the schema's own and the dropped
}

var fields = [nFields]fieldSpec{
	fBucket:            {name: "bucket", aliases: []string{"bucket"}},
	fKey:               {name: "key", aliases: []string{"key"}},
	fVersionID:         {name: "version_id", aliases: []string{"versionid"}},
	fIsLatest:          {name: "is_latest", aliases: []string{"islatest"}, kind: kindBool},
	fIsDeleteMarker:    {name: "is_delete_marker", aliases: []string{"isdeletemarker"}, kind: kindBool},
	fSize:              {name: "size", aliases: []string{"size"}, kind: kindInt},
	fLastModified:      {name: "last_modified_date", aliases: []string{"lastmodifieddate", "lastmodified"}, kind: kindTime},
	fETag:              {name: "e_tag", aliases: []string{"etag"}},
	fStorageClass:      {name: "storage_class", aliases: []string{"storageclass"}},
	fMultipart:         {name: "is_multipart_uploaded", aliases: []string{"ismultipartuploaded"}, kind: kindBool, extra: "is_multipart_uploaded"},
	fReplication:       {name: "replication_status", aliases: []string{"replicationstatus"}, extra: "replication_status"},
	fEncryption:        {name: "encryption_status", aliases: []string{"encryptionstatus"}, extra: "encryption_status"},
	fRetainUntil:       {name: "object_lock_retain_until_date", aliases: []string{"objectlockretainuntildate"}, kind: kindTime, extra: "object_lock_retain_until_date"},
	fLockMode:          {name: "object_lock_mode", aliases: []string{"objectlockmode"}, extra: "object_lock_mode"},
	fLegalHold:         {name: "object_lock_legal_hold_status", aliases: []string{"objectlocklegalholdstatus"}, extra: "object_lock_legal_hold_status"},
	fTiering:           {name: "intelligent_tiering_access_tier", aliases: []string{"intelligenttieringaccesstier"}, extra: "intelligent_tiering_access_tier"},
	fBucketKey:         {name: "bucket_key_status", aliases: []string{"bucketkeystatus"}, extra: "bucket_key_status"},
	fChecksumAlgorithm: {name: "checksum_algorithm", aliases: []string{"checksumalgorithm"}},
	fTieringRefDate: {name: "intelligent_tiering_reference_date", aliases: []string{"intelligenttieringreferencedate"}, kind: kindTime,
		extra: "intelligent_tiering_reference_date"},
}

// compact is a column name as fieldOf compares it.
func compact(name string) string {
	return strings.NewReplacer("_", "", " ", "", "-", "").Replace(strings.ToLower(strings.TrimSpace(name)))
}

// fieldOf is the field a column name names: an inventory's (snake_case in
// Parquet and ORC, CamelCase in CSV: LastModifiedDate, ETag) or an output
// column's (last_modified, etag), which a dataset part and the DuckDB
// runner's staged files carry. -1 for any other column, which is dropped.
func fieldOf(name string) int {
	c := compact(name)
	for i, f := range fields {
		if slices.Contains(f.aliases, c) {
			return i
		}
	}
	return -1
}

// extraColumns are the extra output columns, in their order after the
// schema's: each a field the inventory may hold that Swath's S3 schemas
// have no column for.
var extraColumns = func() []schema.Column[Object] {
	str := func(get func(*Object) string) func(*Object) (string, bool) { return schema.NonEmpty(get) }
	return []schema.Column[Object]{
		{Spec: schema.Spec{Name: "is_multipart_uploaded", Type: schema.Bool}, Bool: func(o *Object) (bool, bool) { return o.Multipart, o.HasMultipart }},
		{Spec: schema.Spec{Name: "replication_status", Type: schema.String}, Str: str(func(o *Object) string { return o.Replication })},
		{Spec: schema.Spec{Name: "encryption_status", Type: schema.String}, Str: str(func(o *Object) string { return o.Encryption })},
		{Spec: schema.Spec{Name: "object_lock_retain_until_date", Type: schema.TimestampMicros}, Int: func(o *Object) (int64, bool) { return o.RetainUntil, o.HasRetainUntil }},
		{Spec: schema.Spec{Name: "object_lock_mode", Type: schema.String}, Str: str(func(o *Object) string { return o.LockMode })},
		{Spec: schema.Spec{Name: "object_lock_legal_hold_status", Type: schema.String}, Str: str(func(o *Object) string { return o.LegalHold })},
		{Spec: schema.Spec{Name: "intelligent_tiering_access_tier", Type: schema.String}, Str: str(func(o *Object) string { return o.TieringTier })},
		{Spec: schema.Spec{Name: "bucket_key_status", Type: schema.String}, Str: str(func(o *Object) string { return o.BucketKeyState })},
		{Spec: schema.Spec{Name: "intelligent_tiering_reference_date", Type: schema.TimestampMicros}, Int: func(o *Object) (int64, bool) { return o.TieringRefDate, o.HasTieringRefDate }},
	}
}()

// objectColumns are the s3-objects/v1 columns' accessors, in the spec's
// order; versionColumns the s3-versions/v1 ones (a delete marker's size is
// null).
var (
	objectColumns = []schema.Column[Object]{
		{Int: func(o *Object) (int64, bool) { return o.Size, o.HasSize }},
		{Int: func(o *Object) (int64, bool) { return o.Mtime, o.HasMtime }},
		{Str: schema.NonEmpty(func(o *Object) string { return o.ETag }), Delta: true},
		{Str: schema.NonEmpty(func(o *Object) string { return o.StorageClass })},
		{Str: func(*Object) (string, bool) { return "", false }}, // owner_id: an inventory has no owner
		{Str: func(*Object) (string, bool) { return "", false }}, // owner_display_name
		{Str: schema.NonEmpty(func(o *Object) string { return o.ChecksumAlgorithm })},
		{Str: func(*Object) (string, bool) { return "", false }}, // checksum_type: not in an inventory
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
		Bytes:   func(o *Object) int64 { return 26 + payloadHeap(o) },
		Heap:    payloadHeap,
	})
}

func payloadHeap(o *Object) int64 {
	return int64(len(o.ETag) + len(o.StorageClass) + len(o.ChecksumAlgorithm) + len(o.VersionID) + len(o.Replication) +
		len(o.Encryption) + len(o.LockMode) + len(o.LegalHold) + len(o.TieringTier) + len(o.BucketKeyState))
}

// newSchema is the dataset's schema: s3-objects/v1, or s3-versions/v1 with
// versions, then the extra columns whose fields the inventory holds
// (present, by field), in extraColumns' order. The registered columns are
// the spec's (schema.Bind); readers ignore the extras (reader.CheckSchema).
func newSchema(versions bool, present [nFields]bool) *schema.Schema[Object] {
	s := objectsSchema
	if versions {
		s = versionsSchema
	}
	s.Columns = slices.Clone(s.Columns)
	for _, c := range extraColumns {
		if present[fieldOf(c.Name)] {
			s.Columns = append(s.Columns, c)
		}
	}
	return &s
}

// compareRows orders rows: by key in unsigned byte order, then a key's
// versions newest first, as S3 lists them: the latest first, then by
// last modified time descending (null last), then by version ID (null
// first). Every mode orders a key's rows by it, so their order never
// depends on the input's.
func compareRows(a, b *Row) int {
	if c := strings.Compare(a.Key, b.Key); c != 0 {
		return c
	}
	return compareVersions(&a.Data, &b.Data)
}

func compareVersions(a, b *Object) int {
	if a.IsLatest != b.IsLatest {
		if a.IsLatest {
			return -1
		}
		return 1
	}
	switch {
	case a.HasMtime != b.HasMtime:
		if a.HasMtime {
			return -1
		}
		return 1
	case a.Mtime != b.Mtime:
		return -cmp.Compare(a.Mtime, b.Mtime)
	}
	switch {
	case (a.VersionID == "") != (b.VersionID == ""):
		if a.VersionID == "" {
			return -1
		}
		return 1
	}
	return strings.Compare(a.VersionID, b.VersionID)
}
