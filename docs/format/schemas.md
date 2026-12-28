# Row schemas

Use the schema ID in the selected manifest to decode the parts of a Swath dataset.

In terminal version listings, the table shows the version ID (empty for an Azure snapshot), latest state and, on S3, delete-marker state in wire order. [Text row formats](../reference/text-rows.md).

## Schema registry

The manifest's `schema_id`, which `swath show` prints on its storage line, says what a row is and which columns
the parts have. SeekParquet declares the key column, uniqueness and ascending order. Swath defines the following row contracts. A schema id is `swath/<row-contract>/vN`: the row contract it names and that contract's version.
Each id fixes the columns a reader may rely on: their names, physical and logical types and nullability, the
key's encoding and uniqueness, and the meaning of a row.

| Schema id | A row is | Key | Keys unique | Longest key |
|---|---|---|---|---|
| `swath/s3-objects/v1` | an S3 current object | UTF-8 (`STRING`) | yes | 1,024 bytes |
| `swath/s3-versions/v1` | an S3 version or delete marker (`--all-versions`) | UTF-8 | no: one row per version | 1,024 bytes |
| `swath/gcs-objects/v1` | a Cloud Storage live object | UTF-8 | yes | 1,024 bytes |
| `swath/gcs-generations/v1` | a Cloud Storage generation, live or noncurrent (`--all-versions`) | UTF-8 | no: one row per generation | 1,024 bytes |
| `swath/azure-objects/v1` | an Azure Blob current blob or hierarchical-namespace directory | UTF-8 | yes | 3,072 bytes (1,024 UTF-16 units) |
| `swath/azure-versions/v1` | an Azure Blob version, snapshot, soft-deleted blob or current blob (`--all-versions`) | UTF-8 | no: one row per entry | 3,072 bytes |
| `swath/vercel-objects/v1` | a current Vercel Blob object | UTF-8 | yes | no schema bound |
| `swath/local-entries/v1` | a filesystem entry below the root, directories included | arbitrary bytes (unannotated `BYTE_ARRAY`) | yes | none |
| `swath/hdfs-entries/v1` | an HDFS file, directory or symlink below the namespace root ([a live listing](../sources/hdfs.md) or [`swath import hdfs-fsimage`](../commands/swath-import-hdfs-fsimage.md)) | arbitrary bytes | yes | 65,536 bytes |
| `swath/external-entries/v1` | an entry of a source Swath does not list, from a listing another tool made ([`swath import listing`](../commands/swath-import-listing.md)) | arbitrary bytes; the import takes UTF-8 alone | yes | 65,536 bytes |

Each `key` is required. Other columns are nullable unless marked required. Every part must contain
every declared column as a top-level, non-repeated field. Look up columns by name and ignore unknown
columns wherever they occur.

A live S3 listing stores each key as the store returned it, URL-decoded when the answer says `EncodingType`
`url`, without checking that it is UTF-8. AWS S3 keys are UTF-8. A key from another store that is not would be
written into a part that SeekParquet's profile-level validation refuses. `swath import s3-inventory` refuses
such a key. A listing that writes a dataset fails when a key longer than its schema's bound reaches the
writer, and an import refuses one; text output has no such bound.

| Type below | Physical and logical Parquet type |
|---|---|
| STRING | `BYTE_ARRAY (STRING)`, UTF-8 |
| binary | Unannotated `BYTE_ARRAY`, arbitrary bytes |
| int64 | `INT64`, signed, either unannotated or `INT(64,true)` |
| uint32, uint64 | `INT32 INT(32,false)` and `INT64 INT(64,false)`. Read the full unsigned range. |
| timestamp | `INT64 TIMESTAMP(MICROS, UTC)` |
| bool | `BOOLEAN` |

The schemas use common names for the same concepts, including `last_modified`, `created_at`,
`deleted_at`, `accessed_at`, `metadata_changed_at` and `storage_class_changed_at`.
`storage_class` includes Azure's access tier. `md5` holds the store's base64 MD5 where supplied.
The event that advances `last_modified` depends on the provider.

### Vercel

In **`swath/vercel-objects/v1`**, `key` is the pathname. `size` (int64) and `last_modified`
(timestamp) are required. `etag` (STRING) is opaque and null if absent or empty. Real
slash-suffixed blobs have rows. Virtual folders have none.

Swath maps the list API's `uploadedAt` to `last_modified`, preserving the UTC microseconds from the
response. Vercel's SDK exposes the whole-second HTTP `Last-Modified` header under the same name.
The listing supplies no separate creation time or guarantee about metadata-only updates. Overwrite
behavior has not been independently qualified live.
[Pinned SDK implementation](https://github.com/vercel/storage/blob/bf0c1c5446618fe86d67a9297cd21a58eb9a7274/packages/blob/src/get.ts#L242-L264).

### Amazon S3

**`swath/s3-objects/v1`** stores the object name in `key`, its length in `size` (int64) and
its modification time in `last_modified` (timestamp). The remaining columns are STRING:

- `etag` removes one pair of surrounding quotes. `storage_class` holds the reported class.
- `owner_id` and `owner_display_name` are null unless the run used `--s3-fetch-owner`.
- `checksum_algorithm` is the first algorithm S3 lists. `checksum_type` is the reported checksum type.
  The ETag, class and checksum fields are null when omitted.

**`swath/s3-versions/v1`** adds `version_id` (STRING, verbatim), `is_latest` (required bool) and
`is_delete_marker` (required bool) to the current-object columns. The string `"null"` is a real
version ID. On a delete marker, `size`, `etag`, `storage_class` and both checksum fields are null.

### Google Cloud Storage

**`swath/gcs-objects/v1`** stores the object name in `key`. The int64 columns are `size`,
`generation` and `metageneration`. The timestamp columns are `last_modified` (JSON API `updated`)
and `created_at` (`timeCreated`). Metadata-only changes advance `last_modified`.

`etag` (the JSON API entity tag), `storage_class`, `md5`, `crc32c` and `content_type` are STRING.
ETags are opaque. Compare content with the listed base64 `md5` or `crc32c`. GCS omits MD5 for composite
objects and both hashes from listings of objects encrypted with customer-managed or customer-supplied keys.

**`swath/gcs-generations/v1`** adds `is_latest` (required bool) and `deleted_at` (timestamp).
`deleted_at` records `timeDeleted`, when a generation became noncurrent. The live generation is
exactly the row whose `deleted_at` is null.

### Azure Blob Storage

**`swath/azure-objects/v1`** uses the blob name as `key`. Every property below is nullable.
`last_modified` can advance on a metadata-only change. Compare content with `md5` when available.
Never compare ETags across stores.

| Column | Type | Listed value |
|---|---|---|
| `size`, `last_modified` | int64, timestamp | `Content-Length` and `Last-Modified` (one-second resolution on the wire). |
| `etag`, `md5` | STRING | Opaque ETag as listed and base64 `Content-MD5`. MD5 is null when absent, including a blob uploaded in blocks without one. |
| `content_type`, `content_encoding` | STRING | Reported content type and encoding. |
| `blob_type`, `storage_class` | STRING | `BlockBlob`, `PageBlob` or `AppendBlob`, and the access tier (`Hot`, `Cool`, `Cold`, `Archive`, etc.). An absent tier is null. `--storage-class` filters on it. |
| `created_at`, `storage_class_changed_at` | timestamp | `Creation-Time` and `Access-Tier-Change-Time`. |
| `storage_class_inferred` | bool | True when the blob uses the account's default tier. |
| `archive_status`, `rehydrate_priority` | STRING | Rehydration status (`rehydrate-pending-to-hot`, `rehydrate-pending-to-cool` or `rehydrate-pending-to-cold`) and priority (`High` or `Standard`). |
| `accessed_at` | timestamp | `LastAccessTime`. Null without account-level access time tracking. Azure updates it at most once per 24 hours. |
| `server_encrypted`, `encryption_scope`, `customer_provided_key_sha256` | bool, STRING, STRING | Reported encryption state, scope and customer-provided key hash. |
| `lease_state` | STRING | `available`, `leased`, `expired`, `breaking` or `broken`. |
| `tag_count` | int64 | Swath stores a zero or omitted count as null. |
| `metadata`, `tags` | STRING | When requested, a JSON object of names to values, keys sorted, `{}` for none. Metadata on a customer-provided-key encrypted blob is unavailable to listing and stays null. DuckDB can extract a value with `metadata->>'$.name'` or parse the object with `json(metadata)`. |
| `immutability_policy_until`, `immutability_policy_mode`, `legal_hold` | timestamp, STRING, bool | When requested, the policy deadline, mode (`Unlocked` or `Locked`) and legal hold (false for none on an applicable blob). |

Swath records the requested optional fields in `collected.columns`. Unknown properties and unrequested
optional fields are null. Swath also writes null for missing times the Azure SDK decodes as
`0001-01-01T00:00:00Z`.

**`swath/azure-versions/v1`** adds the following columns. A soft-deleted blob keeps its size
and metadata and remains stored and billed until purged. Azure has no S3-style delete markers.

| Column | Type | Meaning |
|---|---|---|
| `version_id`, `snapshot` | STRING | Version timestamp as listed, null for a snapshot or blob with no assigned version ID (including on an account without versioning). The snapshot's own timestamp is set only on a snapshot row. |
| `is_latest`, `is_deleted` | required bool | A live current blob present in a current listing, and a soft-deleted entry, respectively. |
| `deleted_at`, `remaining_retention_days` | timestamp, int64 | Deletion time and days until purge, null unless deleted. |

**Hierarchical namespaces.** A directory uses its name with a trailing slash in the current-blob
schema. The source root has no row. There is no extra kind column. Dataset totals and Swath's size
summary count a directory as an object and sum its reported size (normally zero). A trailing slash
can also name a flat namespace's real marker blob. Directory-walk diagnostic counters distinguish
files and directories. Optional metadata, tags and immutability fields stay null on directory rows.

## Filesystem entries

**`swath/local-entries/v1`** stores one row per entry below the root, directories included.
`--no-dirs` omits directory rows and records `no_dirs` in `coverage.filters`.

| Column | Type | Source |
|---|---|---|
| `key` | binary, required | the path relative to the root, prefixed by the held root's key prefix when supplied, `/`-separated with no leading `/`; a directory's ends in `/`; the name's exact bytes |
| `size` | int64 | `st_size` (apparent bytes); a directory row carries its own length. Exclude `kind = 'dir'` when totaling apparent file bytes |
| `last_modified` | timestamp | `st_mtime` |
| `kind` | STRING, required | `file`, `dir`, `symlink`, `fifo`, `socket`, `char_device`, `block_device`, `unknown`; on Windows a junction or a volume mount point is a `symlink` |
| `mode` | uint32 | `st_mode & 0o7777` (permissions, setuid, setgid, sticky) |
| `uid`, `gid`, `nlink` | uint32 | `st_uid`, `st_gid`, `st_nlink`; on Windows `uid` and `gid` are null, and `nlink` is the link count at `--metadata links`, null otherwise; an entry the links tier cannot open or read is left out, and counted unreadable unless it is gone |
| `inode`, `dev` | uint64 | `st_ino`, `st_dev` (statx: `makedev(major, minor)`); on Windows `inode` is the file ID where the filesystem has one (NTFS, ReFS: its low 64 bits) and `dev` is the 32-bit serial number of the volume the entry is stored on, at the stat and links tiers (a junction, mount point or symbolic link has its own volume's, never its target's) |
| `allocated_bytes` | int64 | `st_blocks * 512` (a sparse file can have `allocated_bytes < size`); on Windows the file's directory-listing allocation or a directory's own allocation through a handle. At the links tier a successful file handle read supplies current length and allocation |
| `metadata_changed_at` | timestamp | `st_ctime`; null on Windows |
| `accessed_at` | timestamp | `st_atime`, which `noatime` mounts leave stale and `relatime` (the Linux default) can update on a read when the previous access predates or equals mtime or ctime, or is over a day old |
| `created_at` | timestamp | Linux statx `stx_btime` (`--metadata statx` only, when the filesystem reports it); macOS `st_birthtime` (stat tier); Windows `CreationTime` |
| `link_target` | binary | the `readlink` result, symlinks only (unless `--no-link-target`); exact bytes on Linux and other Unix systems, while the portable engine on Windows writes it with `/` separators (`filepath.ToSlash`) |

Under `--metadata names` the stat columns are null. A held directory may supply a key prefix. See [Listing metadata](swath-metadata.md) for the recorded tier, source root and prefix.

**Totals from a local dataset.** A directory's `size` and `last_modified` belong to the directory itself.
The root has no row, including when a program supplied `HeldRoot.Prefix`. To sum apparent file bytes,
exclude `kind = 'dir'`. Summing every row includes directory lengths. For space on disk, include
directory allocations. SQL counts a hard-linked file once per name.
See [File sizes and hard links](../concepts/sizes.md#how-sizes-are-counted).

A null size or time is unknown. A sum that skips unknown sizes gives a lower bound. If all sizes
are null, as with the names tier, SQL returns null. Count missing values alongside an aggregate, as
Swath does with `size_missing`. A maximum skips missing dates too.

## HDFS entries

**`swath/hdfs-entries/v1`** stores one row per file, directory and symlink of an HDFS namespace, below its root.
[A live listing](../sources/hdfs.md) writes it, and so does an
[import of a NameNode image](../commands/swath-import-hdfs-fsimage.md). An entry that only a snapshot keeps has no row.

| Column | Type | Source |
|---|---|---|
| `key` | binary, required | the path relative to the namespace root, `/`-separated with no leading `/`; a directory's ends in `/`; the names' exact bytes |
| `size` | int64 | a file's length in bytes, whatever its replication; 0 for a symlink, null for a directory |
| `last_modified` | timestamp, required | the modification time, which HDFS keeps in milliseconds |
| `kind` | STRING, required | `file`, `dir` or `symlink` |
| `mode` | uint32, required | the permission bits and the sticky bit |
| `owner`, `group` | STRING | their names; null where the NameNode has none |
| `replication` | uint32 | a file's replication factor; null for a directory, a symlink and an erasure-coded file |
| `block_count` | int64 | a file's blocks, or an erasure-coded file's block groups; null for a directory and a symlink, and for every row of a live listing, as WebHDFS does not say |
| `accessed_at` | timestamp | the access time, which HDFS updates at most once per `dfs.namenode.accesstime.precision` (an hour by default); null for a directory and where none is recorded |
| `inode` | uint64, required | the HDFS file ID |
| `link_target` | binary | a symlink's target, exact bytes, but the target's last name alone in [a listing through an HttpFS gateway](../sources/hdfs.md#limits-and-known-differences); null otherwise |

The rows do not say how much space the files take on DataNodes.

`swath du --from-dataset` totals either's dataset, and Swath's Go inventory view (`reader/view`) reads it as a tree inventory.
Read the parts directly with the [reader package](../../reader/README.md) or with SQL.

## External entries

**`swath/external-entries/v1`** stores one row per entry of a listing another tool made
([`swath import listing`](../commands/swath-import-listing.md)). Swath did not read the source, so the columns say what
that tool did, and are not what a filesystem reported.

| Column | Type | Meaning |
|---|---|---|
| `key` | binary, required | the path relative to the source's address, `source.uri` without the `scope.prefix` that a dataset of a prefix has at its end, so the prefix starts every key; `/`-separated with no leading `/`; a directory's ends in `/` |
| `size` | int64 | bytes, null when unknown; 0 for a `hardlink`, whose bytes its target's row counts. Exclude `kind = 'dir'` when totaling file bytes |
| `last_modified` | timestamp | the time the source gives the entry, null when unknown |
| `kind` | STRING, required | `file`, `dir`, `symlink`, `hardlink` (another name of a file that has its own row) or `other` |
| `link_target` | binary | of a `symlink`, the target as the source has it; of a `hardlink`, the key of the file it names; else null |

A directory may have no row. A part can have more columns, those the listing had beyond these. The manifest's
`origin.extra_columns` lists each with its `name` and `type`: `string`, `binary`, `int64`, `timestamp` or `bool`, the
types above; a date the listing had is a `timestamp`. Two datasets of this schema can have different extra columns, and
a column of the same name can mean something else.
