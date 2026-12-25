// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"bytes"
	"errors"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"
)

// The decoded rows. A nullable column is a pointer, nil for null; a
// required column is a value. Times
// are UTC. Byte values share the seekparquet.Row's memory. Each row keeps
// its Position, so a query continues after it (Position.Cursor), and rows
// of one key stay separate rows, in file order: nothing groups them.

// Position is a row's place in its dataset: its key, and its Offset in its
// group of equal keys (always 0 where keys are unique).
type Position struct {
	Key    []byte
	Offset int64
}

// Cursor returns the cursor after this row, owning its key bytes.
func (p Position) Cursor() *seekparquet.Cursor {
	return &seekparquet.Cursor{Key: bytes.Clone(p.Key), Offset: p.Offset}
}

// S3Object is a swath/s3-objects/v1 row: one current S3 object.
type S3Object struct {
	Position
	Size              *int64
	LastModified      *time.Time
	ETag              *string // without the quotes S3 sends; a multipart "hex-N" kept
	StorageClass      *string
	OwnerID           *string
	OwnerDisplayName  *string
	ChecksumAlgorithm *string
	ChecksumType      *string
}

// S3Version is a swath/s3-versions/v1 row: a version or a delete marker.
// A delete marker's Size, ETag, StorageClass and checksums are nil. The
// first row of a key's group is the latest (IsLatest).
type S3Version struct {
	S3Object
	VersionID      *string // verbatim: "null" is a real version id
	IsLatest       bool
	IsDeleteMarker bool
}

// GCSObject is a swath/gcs-objects/v1 row: one live Cloud Storage object.
type GCSObject struct {
	Position
	Size           *int64
	LastModified   *time.Time // updated
	ETag           *string    // Cloud Storage's etag, not a content hash
	Generation     *int64
	Metageneration *int64
	StorageClass   *string
	MD5            *string // base64, as listed
	CRC32C         *string // base64, as listed
	ContentType    *string
	CreatedAt      *time.Time
}

// GCSGeneration is a swath/gcs-generations/v1 row: one generation, live
// or noncurrent. Rows of a name ascend by generation; the live one is
// IsLatest and has no DeletedAt, and a name may have none.
type GCSGeneration struct {
	GCSObject
	IsLatest  bool
	DeletedAt *time.Time
}

// VercelObject is a swath/vercel-objects/v1 row. LastModified records the upload
// time Vercel reports for the current blob. ETag is opaque.
type VercelObject struct {
	Position
	Size         int64
	LastModified time.Time
	ETag         *string
}

// AzureObject is a swath/azure-objects/v1 row: one current Azure blob.
type AzureObject struct {
	Position
	Size         *int64
	LastModified *time.Time // Last-Modified, 1 s resolution; moves on metadata writes
	ETag         *string    // opaque, not a content hash
	MD5          *string    // base64, as listed
	ContentType  *string
	BlobType     *string // BlockBlob, PageBlob or AppendBlob
	StorageClass *string // the access tier
	CreatedAt    *time.Time
	// The other properties: nil where Azure lists none.
	StorageClassInferred      *bool
	StorageClassChangedAt     *time.Time
	ArchiveStatus             *string // rehydrate-pending-to-hot, -cool or -cold
	RehydratePriority         *string
	AccessedAt                *time.Time // only with the account's last access tracking on
	ContentEncoding           *string
	ServerEncrypted           *bool
	EncryptionScope           *string
	CustomerProvidedKeySHA256 *string
	LeaseState                *string
	TagCount                  *int64
	// Asked for (nil unless the run asked): user metadata and blob index
	// tags as JSON objects, keys sorted; the immutability policy and the
	// legal hold.
	Metadata                *string
	Tags                    *string
	ImmutabilityPolicyUntil *time.Time
	ImmutabilityPolicyMode  *string
	LegalHold               *bool
}

// AzureVersion is a swath/azure-versions/v1 row: one entry of a blob
// name, a version, a snapshot or a soft-deleted blob (or the current
// blob), consecutive with the name's other entries in Azure's order:
// snapshots and versions oldest first, the current blob last.
type AzureVersion struct {
	AzureObject
	VersionID              *string // null for a snapshot, and on an account without versioning
	IsLatest               bool    // the name's current blob, live: the row a current listing has
	Snapshot               *string // the snapshot's time, as listed; null unless a snapshot
	IsDeleted              bool    // soft-deleted
	DeletedAt              *time.Time
	RemainingRetentionDays *int64
}

// LocalEntry is a swath/local-entries/v1 row: one filesystem entry below the root.
// Key is the path's bytes, which need not be UTF-8.
type LocalEntry struct {
	Position
	Size              *int64
	LastModified      *time.Time
	Kind              string // file, dir, symlink, fifo, socket, char_device, block_device, unknown
	Mode              *uint32
	UID               *uint32
	GID               *uint32
	Nlink             *uint32
	Inode             *uint64
	Dev               *uint64
	AllocatedBytes    *int64
	MetadataChangedAt *time.Time // ctime
	AccessedAt        *time.Time // atime
	CreatedAt         *time.Time // birth time
	LinkTarget        *[]byte
}

// HDFSEntry is a swath/hdfs-entries/v1 row: one inode below the root of an
// HDFS namespace. Key is the path's bytes, a directory's with a final "/".
type HDFSEntry struct {
	Position
	Size         *int64 // a file's logical length; null for a directory
	LastModified time.Time
	Kind         string // file, dir, symlink
	Mode         uint32
	Owner        *string
	Group        *string
	Replication  *uint32 // null where HDFS has none, an erasure-coded file's included
	BlockCount   *int64
	AccessedAt   *time.Time
	Inode        uint64 // the HDFS file ID
	LinkTarget   *[]byte
}

// ExternalEntry is a swath/external-entries/v1 row: one entry of a tree
// that another tool listed. Key is the path's bytes; every field but Kind is
// nil where the listing did not say. The dataset's extra columns, which its
// origin names, are not decoded.
type ExternalEntry struct {
	Position
	Size         *int64 // 0 for a hardlink: its bytes are LinkTarget's
	LastModified *time.Time
	Kind         string  // file, dir, symlink, hardlink or other
	LinkTarget   *[]byte // a symlink's target as written, or the key a hardlink shares bytes with
}

// The decoders read a row of a range or listing that projected the
// schema's columns (SchemaSpec.ColumnNames). A column the row does not
// carry, a part lacking a column, or a value of another type is a SemanticError of KindSchema; a null in a required
// column is one of KindRow.

// DecodeVercelObject decodes a swath/vercel-objects/v1 row.
func DecodeVercelObject(row seekparquet.Row) (VercelObject, error) {
	d := decoder{spec: schemas[VercelObjectsV1], row: &row}
	o := VercelObject{Position: d.position(), Size: d.required("size").Int64(),
		LastModified: time.UnixMicro(d.required("last_modified").Int64()).UTC(), ETag: d.string("etag")}
	return o, d.err
}

// DecodeAzureObject decodes a swath/azure-objects/v1 row.
func DecodeAzureObject(row seekparquet.Row) (AzureObject, error) {
	d := decoder{spec: schemas[AzureObjectsV1], row: &row}
	o := d.azureObject()
	return o, d.err
}

func (d *decoder) azureObject() AzureObject {
	return AzureObject{Position: d.position(), Size: d.int64("size"), LastModified: d.time("last_modified"),
		ETag: d.string("etag"), MD5: d.string("md5"), ContentType: d.string("content_type"),
		BlobType: d.string("blob_type"), StorageClass: d.string("storage_class"), CreatedAt: d.time("created_at"),
		StorageClassInferred: d.bool("storage_class_inferred"), StorageClassChangedAt: d.time("storage_class_changed_at"),
		ArchiveStatus: d.string("archive_status"), RehydratePriority: d.string("rehydrate_priority"),
		AccessedAt: d.time("accessed_at"), ContentEncoding: d.string("content_encoding"),
		ServerEncrypted: d.bool("server_encrypted"), EncryptionScope: d.string("encryption_scope"),
		CustomerProvidedKeySHA256: d.string("customer_provided_key_sha256"), LeaseState: d.string("lease_state"),
		TagCount: d.int64("tag_count"), Metadata: d.string("metadata"), Tags: d.string("tags"),
		ImmutabilityPolicyUntil: d.time("immutability_policy_until"), ImmutabilityPolicyMode: d.string("immutability_policy_mode"),
		LegalHold: d.bool("legal_hold")}
}

// DecodeS3Object decodes a swath/s3-objects/v1 row.
func DecodeS3Object(row seekparquet.Row) (S3Object, error) {
	d := decoder{spec: schemas[S3ObjectsV1], row: &row}
	o := d.s3Object()
	return o, d.err
}

// DecodeS3Version decodes a swath/s3-versions/v1 row.
func DecodeS3Version(row seekparquet.Row) (S3Version, error) {
	d := decoder{spec: schemas[S3VersionsV1], row: &row}
	v := S3Version{S3Object: d.s3Object(), VersionID: d.string("version_id"),
		IsLatest: d.required("is_latest").Boolean(), IsDeleteMarker: d.required("is_delete_marker").Boolean()}
	return v, d.err
}

// DecodeGCSObject decodes a swath/gcs-objects/v1 row.
func DecodeGCSObject(row seekparquet.Row) (GCSObject, error) {
	d := decoder{spec: schemas[GCSObjectsV1], row: &row}
	o := d.gcsObject()
	return o, d.err
}

// DecodeGCSGeneration decodes a swath/gcs-generations/v1 row.
func DecodeGCSGeneration(row seekparquet.Row) (GCSGeneration, error) {
	d := decoder{spec: schemas[GCSGenerationsV1], row: &row}
	g := GCSGeneration{GCSObject: d.gcsObject(), IsLatest: d.required("is_latest").Boolean(), DeletedAt: d.time("deleted_at")}
	return g, d.err
}

// DecodeAzureVersion decodes a swath/azure-versions/v1 row.
func DecodeAzureVersion(row seekparquet.Row) (AzureVersion, error) {
	d := decoder{spec: schemas[AzureVersionsV1], row: &row}
	v := AzureVersion{AzureObject: d.azureObject(), VersionID: d.string("version_id"),
		IsLatest: d.required("is_latest").Boolean(), Snapshot: d.string("snapshot"), IsDeleted: d.required("is_deleted").Boolean(),
		DeletedAt: d.time("deleted_at"), RemainingRetentionDays: d.int64("remaining_retention_days")}
	return v, d.err
}

// DecodeLocalEntry decodes a swath/local-entries/v1 row.
func DecodeLocalEntry(row seekparquet.Row) (LocalEntry, error) {
	d := decoder{spec: schemas[LocalV1], row: &row}
	e := LocalEntry{Position: d.position(), Size: d.int64("size"), LastModified: d.time("last_modified"),
		Kind: string(d.required("kind").Bytes()), Mode: d.uint32("mode"), UID: d.uint32("uid"), GID: d.uint32("gid"),
		Nlink: d.uint32("nlink"), Inode: d.uint64("inode"), Dev: d.uint64("dev"), AllocatedBytes: d.int64("allocated_bytes"),
		MetadataChangedAt: d.time("metadata_changed_at"), AccessedAt: d.time("accessed_at"), CreatedAt: d.time("created_at"),
		LinkTarget: d.bytes("link_target")}
	return e, d.err
}

// DecodeHDFSEntry decodes a swath/hdfs-entries/v1 row.
func DecodeHDFSEntry(row seekparquet.Row) (HDFSEntry, error) {
	d := decoder{spec: schemas[HDFSEntriesV1], row: &row}
	e := HDFSEntry{Position: d.position(), Size: d.int64("size"), LastModified: time.UnixMicro(d.required("last_modified").Int64()).UTC(),
		Kind: string(d.required("kind").Bytes()), Mode: d.required("mode").Uint32(), Owner: d.string("owner"), Group: d.string("group"),
		Replication: d.uint32("replication"), BlockCount: d.int64("block_count"), AccessedAt: d.time("accessed_at"),
		Inode: d.required("inode").Uint64(), LinkTarget: d.bytes("link_target")}
	return e, d.err
}

// DecodeExternalEntry decodes a swath/external-entries/v1 row.
func DecodeExternalEntry(row seekparquet.Row) (ExternalEntry, error) {
	d := decoder{spec: schemas[ExternalV1], row: &row}
	e := ExternalEntry{Position: d.position(), Size: d.int64("size"), LastModified: d.time("last_modified"),
		Kind: string(d.required("kind").Bytes()), LinkTarget: d.bytes("link_target")}
	return e, d.err
}

// decoder reads one row's columns of one schema; after the first error
// every read returns its zero value and err holds the error.
type decoder struct {
	spec SchemaSpec
	row  *seekparquet.Row
	err  error
}

func (d *decoder) position() Position { return Position{Key: d.row.Key, Offset: d.row.Offset} }

func (d *decoder) s3Object() S3Object {
	return S3Object{Position: d.position(), Size: d.int64("size"), LastModified: d.time("last_modified"),
		ETag: d.string("etag"), StorageClass: d.string("storage_class"), OwnerID: d.string("owner_id"),
		OwnerDisplayName: d.string("owner_display_name"), ChecksumAlgorithm: d.string("checksum_algorithm"),
		ChecksumType: d.string("checksum_type")}
}

func (d *decoder) gcsObject() GCSObject {
	return GCSObject{Position: d.position(), Size: d.int64("size"), LastModified: d.time("last_modified"),
		ETag: d.string("etag"), Generation: d.int64("generation"), Metageneration: d.int64("metageneration"),
		StorageClass: d.string("storage_class"), MD5: d.string("md5"), CRC32C: d.string("crc32c"),
		ContentType: d.string("content_type"), CreatedAt: d.time("created_at")}
}

// kinds is the physical kind of each column type's values.
var kinds = [...]seekparquet.Kind{
	TypeString: seekparquet.KindByteArray, TypeInt32: seekparquet.KindInt32, TypeInt64: seekparquet.KindInt64,
	TypeTimestampMicros: seekparquet.KindInt64, TypeBool: seekparquet.KindBoolean, TypeUint32: seekparquet.KindInt32,
	TypeUint64: seekparquet.KindInt64, TypeBinary: seekparquet.KindByteArray,
}

var errNotProjected = errors.New("not projected: read the schema's columns (SchemaSpec.ColumnNames)")

// value returns the named column's value, ok false for a null. The name
// is the schema's: a name it lacks is this package's bug.
func (d *decoder) value(name string) (v seekparquet.Value, ok bool) {
	if d.err != nil {
		return v, false
	}
	spec, found := d.spec.Column(name)
	if !found {
		panic("reader: " + string(d.spec.ID) + " has no column " + name)
	}
	v, found = d.row.Value(name)
	switch {
	case !found:
		d.err = &SemanticError{Kind: KindSchema, Column: name, Row: d.at(), Err: errNotProjected}
	case v.Absent():
		d.err = semantic(KindSchema, name, d.at(), "absent from the row's part")
	case v.IsNull():
		if spec.Required {
			d.err = semantic(KindRow, name, d.at(), "null in a required column")
		}
		return v, false
	case v.Kind() != kinds[spec.Type]:
		d.err = semantic(KindSchema, name, d.at(), "a %s value, the schema's type is %s", v.Kind(), kinds[spec.Type])
	default:
		return v, true
	}
	return v, false
}

func (d *decoder) at() *Position {
	p := d.position()
	return &p
}

// required reads a required column: the zero value only with d.err set.
func (d *decoder) required(name string) seekparquet.Value {
	v, _ := d.value(name)
	return v
}

func (d *decoder) int64(name string) *int64 {
	v, ok := d.value(name)
	if !ok {
		return nil
	}
	n := v.Int64()
	return &n
}

func (d *decoder) bool(name string) *bool {
	v, ok := d.value(name)
	if !ok {
		return nil
	}
	b := v.Boolean()
	return &b
}

func (d *decoder) uint32(name string) *uint32 {
	v, ok := d.value(name)
	if !ok {
		return nil
	}
	n := v.Uint32()
	return &n
}

func (d *decoder) uint64(name string) *uint64 {
	v, ok := d.value(name)
	if !ok {
		return nil
	}
	n := v.Uint64()
	return &n
}

func (d *decoder) time(name string) *time.Time {
	v, ok := d.value(name)
	if !ok {
		return nil
	}
	t := time.UnixMicro(v.Int64()).UTC()
	return &t
}

func (d *decoder) string(name string) *string {
	v, ok := d.value(name)
	if !ok {
		return nil
	}
	s := string(v.Bytes())
	return &s
}

func (d *decoder) bytes(name string) *[]byte {
	v, ok := d.value(name)
	if !ok {
		return nil
	}
	b := v.Bytes()
	return &b
}
