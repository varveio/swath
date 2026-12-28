// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"maps"
	"slices"
)

// SchemaID is a dataset's schema id: the manifest's schema_id and every
// part footer's seekparquet.schema_id.
type SchemaID string

// The schema ids swath writes.
const (
	S3ObjectsV1      SchemaID = "swath/s3-objects/v1"       // S3 current objects
	S3VersionsV1     SchemaID = "swath/s3-versions/v1"      // S3 versions and delete markers (--all-versions)
	GCSObjectsV1     SchemaID = "swath/gcs-objects/v1"      // Cloud Storage live objects
	GCSGenerationsV1 SchemaID = "swath/gcs-generations/v1"  // Cloud Storage generations (--all-versions)
	AzureObjectsV1   SchemaID = "swath/azure-objects/v1"    // Azure Blob current blobs
	AzureVersionsV1  SchemaID = "swath/azure-versions/v1"   // Azure Blob versions, snapshots and soft-deleted blobs (--all-versions)
	VercelObjectsV1  SchemaID = "swath/vercel-objects/v1"   // Vercel Blob current objects
	LocalV1          SchemaID = "swath/local-entries/v1"    // a filesystem tree
	HDFSEntriesV1    SchemaID = "swath/hdfs-entries/v1"     // an HDFS namespace
	ExternalV1       SchemaID = "swath/external-entries/v1" // a tree of a source swath does not list, from another tool's listing
)

// ColumnType is a column's physical and logical Parquet type.
type ColumnType uint8

const (
	TypeString          ColumnType = iota // BYTE_ARRAY (STRING): UTF-8
	TypeInt32                             // INT32, signed
	TypeInt64                             // INT64, signed
	TypeTimestampMicros                   // INT64 TIMESTAMP(MICROS, UTC)
	TypeBool                              // BOOLEAN
	TypeUint32                            // INT32 INT(32, unsigned)
	TypeUint64                            // INT64 INT(64, unsigned)
	TypeBinary                            // BYTE_ARRAY, unannotated: arbitrary bytes
)

// ColumnSpec is one column of a schema.
type ColumnSpec struct {
	Name string
	Type ColumnType
	// Required: the column is never null. Every column is in every part.
	Required bool
}

// EntryModel describes how a schema's rows model its source's entries.
type EntryModel string

const (
	// EntryObject is a flat key-value object store (current objects or
	// versions). Keys have no directory rows; "/" is only a delimiter.
	EntryObject EntryModel = "object"
	// EntryLocal is a local filesystem tree with POSIX stat metadata
	// (device, inode, link count, allocated blocks) and directory rows
	// ending in "/".
	EntryLocal EntryModel = "local"
	// EntryTree is a hierarchical tree of files, directories, links and
	// other entries without local filesystem allocation or mount-boundary
	// semantics (such as an HDFS namespace or an external listing).
	EntryTree EntryModel = "tree"
)

// SchemaSpec is a schema id's key, entry model and columns.
type SchemaSpec struct {
	ID SchemaID
	// EntryModel describes how the schema's rows model its source's entries:
	// EntryObject, EntryLocal or EntryTree.
	EntryModel EntryModel
	// SourceKind is the canonical source.kind of datasets written with this
	// schema ("s3", "gcs", "azure", "vercel", "local", "hdfs" or "external").
	SourceKind string
	// ManifestRowsAreFiles reports whether the manifest's total row count
	// equals the number of regular files or current objects in the dataset.
	// True for current-object schemas; false for versions schemas (whose
	// rows include noncurrent versions or delete markers) and local or tree
	// schemas (whose rows include directories, links or other entries).
	ManifestRowsAreFiles bool
	// Key is the key column: "key", required, TypeString where the source
	// guarantees UTF-8, else TypeBinary.
	Key ColumnSpec
	// UniqueKeys: every key is unique. False for the versions schemas,
	// whose keys repeat on consecutive rows, in the service's order within
	// the key, and never across parts.
	UniqueKeys bool
	// MaxKeyBytes is the longest key, 0 for no bound.
	MaxKeyBytes int
	// Columns are the columns after the key, in order.
	Columns []ColumnSpec
	// Versions names the columns that carry a versions schema's roles; the
	// zero value for a schema whose rows are not versions.
	Versions VersionSpec
}

// VersionSpec names the columns of a versions schema (a key's versions as
// consecutive rows) by role, so a consumer interprets the rows of any such
// schema from its spec instead of from the column names. ID and Latest are
// set; a versions schema has repeating keys (UniqueKeys false).
type VersionSpec struct {
	// ID is the version's identifier: a string column, or a signed INT64
	// column whose value is the identifier in decimal. Null on a row
	// without one.
	ID string
	// Latest is a required boolean column: true on the key's latest row.
	Latest string
	// DeleteMarker, if set, is a required boolean column: true on a row
	// that is a delete marker (no object, no bytes) rather than a version
	// of the object. A schema without it has no delete markers.
	DeleteMarker string
}

// Column returns the named column (the key included).
func (s SchemaSpec) Column(name string) (ColumnSpec, bool) {
	if name == s.Key.Name {
		return s.Key, true
	}
	i := slices.IndexFunc(s.Columns, func(c ColumnSpec) bool { return c.Name == name })
	if i < 0 {
		return ColumnSpec{}, false
	}
	return s.Columns[i], true
}

// ColumnNames returns the names of the columns after the key, in order:
// the projection a decoder of the schema reads.
func (s SchemaSpec) ColumnNames() []string {
	names := make([]string, len(s.Columns))
	for i, c := range s.Columns {
		names[i] = c.Name
	}
	return names
}

// Schema returns the spec of a schema id swath writes, and false for any
// other id.
func Schema(id SchemaID) (SchemaSpec, bool) {
	s, ok := schemas[id]
	if !ok {
		return SchemaSpec{}, false
	}
	s.Columns = slices.Clone(s.Columns)
	return s, true
}

// SchemaIDs returns every schema id swath writes, sorted.
func SchemaIDs() []SchemaID {
	return slices.Sorted(maps.Keys(schemas))
}

// maxObjectKeyBytes is the longest S3 key and Cloud Storage object name;
// maxBlobNameBytes the longest Azure blob name (1,024 UTF-16 code units).
const maxObjectKeyBytes, maxBlobNameBytes = 1024, 3072

// maxHDFSKeyBytes is the longest key of an HDFS entry swath writes. HDFS
// creates no path over 24,000 bytes, but the rename of a directory can
// leave longer ones below it. An external listing's keys have the same bound.
const maxHDFSKeyBytes = 64 << 10

var (
	textKey   = ColumnSpec{Name: "key", Type: TypeString, Required: true}
	binaryKey = ColumnSpec{Name: "key", Type: TypeBinary, Required: true}

	// s3Columns: every S3 column is nullable. etag and storage_class are
	// null when S3 omits them, the owner columns unless the listing asked
	// for owners, the checksum columns when S3 omits them.
	s3Columns = []ColumnSpec{
		{Name: "size", Type: TypeInt64},
		{Name: "last_modified", Type: TypeTimestampMicros},
		{Name: "etag", Type: TypeString},
		{Name: "storage_class", Type: TypeString},
		{Name: "owner_id", Type: TypeString},
		{Name: "owner_display_name", Type: TypeString},
		{Name: "checksum_algorithm", Type: TypeString},
		{Name: "checksum_type", Type: TypeString},
	}
	gcsColumns = []ColumnSpec{
		{Name: "size", Type: TypeInt64},
		{Name: "last_modified", Type: TypeTimestampMicros},
		{Name: "etag", Type: TypeString},
		{Name: "generation", Type: TypeInt64},
		{Name: "metageneration", Type: TypeInt64},
		{Name: "storage_class", Type: TypeString},
		{Name: "md5", Type: TypeString},
		{Name: "crc32c", Type: TypeString},
		{Name: "content_type", Type: TypeString},
		{Name: "created_at", Type: TypeTimestampMicros},
	}
	// azureColumns: every column is nullable: md5 and storage_class where
	// Azure lists none, the others where a listing omits them. metadata,
	// tags and the immutability columns are null unless the run asked for
	// them.
	azureColumns = []ColumnSpec{
		{Name: "size", Type: TypeInt64},
		{Name: "last_modified", Type: TypeTimestampMicros},
		{Name: "etag", Type: TypeString},
		{Name: "md5", Type: TypeString},
		{Name: "content_type", Type: TypeString},
		{Name: "blob_type", Type: TypeString},
		{Name: "storage_class", Type: TypeString},
		{Name: "created_at", Type: TypeTimestampMicros},
		{Name: "storage_class_inferred", Type: TypeBool},
		{Name: "storage_class_changed_at", Type: TypeTimestampMicros},
		{Name: "archive_status", Type: TypeString},
		{Name: "rehydrate_priority", Type: TypeString},
		{Name: "accessed_at", Type: TypeTimestampMicros},
		{Name: "content_encoding", Type: TypeString},
		{Name: "server_encrypted", Type: TypeBool},
		{Name: "encryption_scope", Type: TypeString},
		{Name: "customer_provided_key_sha256", Type: TypeString},
		{Name: "lease_state", Type: TypeString},
		{Name: "tag_count", Type: TypeInt64},
		{Name: "metadata", Type: TypeString},
		{Name: "tags", Type: TypeString},
		{Name: "immutability_policy_until", Type: TypeTimestampMicros},
		{Name: "immutability_policy_mode", Type: TypeString},
		{Name: "legal_hold", Type: TypeBool},
	}
)

var schemas = map[SchemaID]SchemaSpec{
	VercelObjectsV1: {ID: VercelObjectsV1, EntryModel: EntryObject, SourceKind: "vercel", ManifestRowsAreFiles: true, Key: textKey, UniqueKeys: true, Columns: []ColumnSpec{
		{Name: "size", Type: TypeInt64, Required: true},
		{Name: "last_modified", Type: TypeTimestampMicros, Required: true},
		{Name: "etag", Type: TypeString},
	}},
	S3ObjectsV1: {ID: S3ObjectsV1, EntryModel: EntryObject, SourceKind: "s3", ManifestRowsAreFiles: true, Key: textKey, UniqueKeys: true, MaxKeyBytes: maxObjectKeyBytes, Columns: s3Columns},
	// The s3-objects/v1 columns, size null on delete markers, then the
	// version's identity.
	S3VersionsV1: {ID: S3VersionsV1, EntryModel: EntryObject, SourceKind: "s3", Key: textKey, MaxKeyBytes: maxObjectKeyBytes, Columns: concat(s3Columns,
		ColumnSpec{Name: "version_id", Type: TypeString},
		ColumnSpec{Name: "is_latest", Type: TypeBool, Required: true},
		ColumnSpec{Name: "is_delete_marker", Type: TypeBool, Required: true}),
		Versions: VersionSpec{ID: "version_id", Latest: "is_latest", DeleteMarker: "is_delete_marker"}},
	GCSObjectsV1: {ID: GCSObjectsV1, EntryModel: EntryObject, SourceKind: "gcs", ManifestRowsAreFiles: true, Key: textKey, UniqueKeys: true, MaxKeyBytes: maxObjectKeyBytes, Columns: gcsColumns},
	// The gcs-objects/v1 columns, then is_latest (the live generation)
	// and deleted_at: null for the live generation.
	GCSGenerationsV1: {ID: GCSGenerationsV1, EntryModel: EntryObject, SourceKind: "gcs", Key: textKey, MaxKeyBytes: maxObjectKeyBytes, Columns: concat(gcsColumns,
		ColumnSpec{Name: "is_latest", Type: TypeBool, Required: true},
		ColumnSpec{Name: "deleted_at", Type: TypeTimestampMicros}),
		Versions: VersionSpec{ID: "generation", Latest: "is_latest"}},
	AzureObjectsV1: {ID: AzureObjectsV1, EntryModel: EntryObject, SourceKind: "azure", ManifestRowsAreFiles: true, Key: textKey, UniqueKeys: true, MaxKeyBytes: maxBlobNameBytes, Columns: azureColumns},
	// The azure-objects/v1 columns, then the entry's identity: its
	// version id (null for a snapshot, and on an account without
	// versioning), is_latest (the name's current blob: what a current
	// listing lists), its snapshot time (null unless a snapshot), whether
	// it is soft-deleted, when, and the days its retention has left.
	AzureVersionsV1: {ID: AzureVersionsV1, EntryModel: EntryObject, SourceKind: "azure", Key: textKey, MaxKeyBytes: maxBlobNameBytes, Columns: concat(azureColumns,
		ColumnSpec{Name: "version_id", Type: TypeString},
		ColumnSpec{Name: "is_latest", Type: TypeBool, Required: true},
		ColumnSpec{Name: "snapshot", Type: TypeString},
		ColumnSpec{Name: "is_deleted", Type: TypeBool, Required: true},
		ColumnSpec{Name: "deleted_at", Type: TypeTimestampMicros},
		ColumnSpec{Name: "remaining_retention_days", Type: TypeInt64}),
		Versions: VersionSpec{ID: "version_id", Latest: "is_latest"}},
	// Names are bytes; identifiers are unsigned; allocated_bytes is
	// st_blocks × 512, metadata_changed_at is ctime, accessed_at atime and
	// created_at the birth time.
	LocalV1: {ID: LocalV1, EntryModel: EntryLocal, SourceKind: "local", Key: binaryKey, UniqueKeys: true, Columns: []ColumnSpec{
		{Name: "size", Type: TypeInt64},
		{Name: "last_modified", Type: TypeTimestampMicros},
		{Name: "kind", Type: TypeString, Required: true},
		{Name: "mode", Type: TypeUint32},
		{Name: "uid", Type: TypeUint32},
		{Name: "gid", Type: TypeUint32},
		{Name: "nlink", Type: TypeUint32},
		{Name: "inode", Type: TypeUint64},
		{Name: "dev", Type: TypeUint64},
		{Name: "allocated_bytes", Type: TypeInt64},
		{Name: "metadata_changed_at", Type: TypeTimestampMicros},
		{Name: "accessed_at", Type: TypeTimestampMicros},
		{Name: "created_at", Type: TypeTimestampMicros},
		{Name: "link_target", Type: TypeBinary},
	}},
	// Names are bytes; size is a file's logical length, null for a
	// directory; replication is null where HDFS has none (directories,
	// symlinks, erasure-coded files); inode is the HDFS file ID.
	HDFSEntriesV1: {ID: HDFSEntriesV1, EntryModel: EntryTree, SourceKind: "hdfs", Key: binaryKey, UniqueKeys: true, MaxKeyBytes: maxHDFSKeyBytes, Columns: []ColumnSpec{
		{Name: "size", Type: TypeInt64},
		{Name: "last_modified", Type: TypeTimestampMicros, Required: true},
		{Name: "kind", Type: TypeString, Required: true},
		{Name: "mode", Type: TypeUint32, Required: true},
		{Name: "owner", Type: TypeString},
		{Name: "group", Type: TypeString},
		{Name: "replication", Type: TypeUint32},
		{Name: "block_count", Type: TypeInt64},
		{Name: "accessed_at", Type: TypeTimestampMicros},
		{Name: "inode", Type: TypeUint64, Required: true},
		{Name: "link_target", Type: TypeBinary},
	}},
	// Names are bytes. Every value but the kind is the listing's word, null
	// where it has none. A hardlink's size is 0: its bytes are those of the
	// entry link_target names. What else a listing gives is in extra columns.
	ExternalV1: {ID: ExternalV1, EntryModel: EntryTree, SourceKind: "external", Key: binaryKey, UniqueKeys: true, MaxKeyBytes: maxHDFSKeyBytes, Columns: []ColumnSpec{
		{Name: "size", Type: TypeInt64},
		{Name: "last_modified", Type: TypeTimestampMicros},
		{Name: "kind", Type: TypeString, Required: true},
		{Name: "link_target", Type: TypeBinary},
	}},
}

func concat(cols []ColumnSpec, more ...ColumnSpec) []ColumnSpec {
	return append(slices.Clone(cols), more...)
}
