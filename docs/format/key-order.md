# Key and version order

Use the selected manifest's entries to read a Swath dataset in stored order. SeekParquet defines
the byte comparison and part bounds. The Swath schema determines whether a key can repeat and
what order means within a group of versions.

## Keys and order

Compare keys as unsigned bytes, from left to right. A shorter prefix comes first.
Cloud keys contain the provider's UTF-8 bytes. A filesystem key can contain bytes that are invalid
UTF-8. Preserve case, Unicode spelling and the stored separators. Do not normalize names or compare
them using a locale's text collation.

Decode `min_key_base64` and `max_key_base64` using standard base64 before comparing. They bound the
first and last **selected** keys, inclusive. Within an entry, keys ascend strictly for a unique-key
schema and may be equal for a versions schema. In manifest order, every entry's minimum must be
strictly greater than the previous entry's maximum, even when keys may repeat within a part.
These rules apply to logical row ranges in a sliced snapshot too.
See [Read the selected entries](manifest.md#read-the-selected-entries).

For example, a local directory can contain two single-byte names, one ASCII and one invalid in
UTF-8. For a committed initial listing, DuckDB can display the first part's bounds as hexadecimal
without converting the keys to text:

<!-- example: binary-bounds -->
```bash
duckdb -csv -c "
  SELECT hex(from_base64(parts[1].min_key_base64)) AS first_hex,
         hex(from_base64(parts[1].max_key_base64)) AS last_hex
  FROM read_json('media-inventory/manifest.json');"
```

<!-- example: bounds -->
```text
first_hex,last_hex
61,FF
```

Azure List Blobs returns UTF-16 code-unit order. For example, it places characters at U+10000 and
above before U+E000 through U+FFFF. Swath reorders Azure names into the same unsigned UTF-8 byte
order as other cloud parts.

## Version groups

Swath keeps all versions of a key consecutive in one part. The size target, maximum row count and
part interval take effect at a key boundary. A part can exceed a target by one key's history,
and the interval does not cap the time spent waiting for that group. Ranges also split between
keys. One worker reads a long history page by page, and resume starts beyond a whole committed key.

| Schema | Order before filtering | Predicate for current objects |
|---|---|---|
| `swath/s3-versions/v1` | Service order, newest first, with delete markers interleaved. An S3 Inventory import [makes its own order](#imported-versions) of versions of the same time. If a latest row is reported, it must be first. A latest delete marker means the key is deleted. | `is_latest AND NOT is_delete_marker` |
| `swath/gcs-generations/v1` | Strictly ascending numeric `generation` within the key. Swath refuses out-of-order generations. The last is the newest, and it is live only if `deleted_at` is null. A key can have no live generation. | `is_latest` |
| `swath/azure-versions/v1` | Service order by time within the name. Snapshots and versions are oldest first, the base blob or current version last when present. A deleted versioned blob can have only previous versions, and a soft-deleted blob only deleted rows. | `is_latest` |

An S3-compatible store marking a later entry latest stops the listing (exit 1, cause `protocol`).
That run cannot resume. List again after fixing the store or selecting the applicable
[Backblaze B2 adaptation](../sources/s3-endpoints.md#backblaze-b2). S3 rows carry the service's `is_delete_marker`
and `is_latest` values. On B2 Swath repairs order and clears `is_latest` for the marker's key on a
version-ID continuation page.
An unfiltered S3 group can have no reported latest row. A filter can also remove a key's latest version
on any provider. In particular, size filters never match an S3 delete marker. Apply the row predicate
even if you read the first or last row of every group. A version ID of `"null"` is a literal string
on S3, including for an object written while versioning was off. See [Row schemas](schemas.md).

### Imported versions

An S3 Inventory report does not record the service's order. `swath import s3-inventory` puts a
key's latest version first, then the others by modification time, newest first, and by version ID when the times are
equal. The order of two versions of one second then says nothing of which came first.

## Recover physical order in SQL

A SQL scan has no implicit result order. Sorting only by key leaves ties unresolved, and two S3
entries can share the same modification time to the second. Use the part's position in the manifest
and the physical row number in the file.

This DuckDB query reads a **nonempty initial** S3 versions dataset in `versions/` with no `CURRENT`.
It builds its file list in manifest order before reading. An empty parts array selects zero rows
without a Parquet scan. For selected snapshots with slices, use the
[snapshot-aware reader](../../reader/README.md#the-inventory-view).

<!-- version-order:begin -->
```bash
duckdb -csv -c "
  SET VARIABLE files = (
    SELECT list('versions/' || entry.path ORDER BY ordinal)
    FROM read_json('versions/manifest.json') AS m,
         UNNEST(m.parts) WITH ORDINALITY AS p(entry, ordinal)
  );
  SELECT key, version_id, is_latest, is_delete_marker
  FROM read_parquet(getvariable('files'), filename = true, file_row_number = true)
  ORDER BY list_position(getvariable('files'), filename), file_row_number
  LIMIT 3;"
```
<!-- version-order:end -->

These rows come from a captured ListObjectVersions page (`internal/source/s3/client/testdata/versions/ties.xml`)
replayed through a local fake. The first two have identical modification times. Their positions
preserve the reported order of the version and delete marker.

<!-- version-rows:begin -->
```text
key,version_id,is_latest,is_delete_marker
.gitattributes,W7XhFybg6tj2sEWlqcifTfYfJeQYp0D9,true,false
.gitattributes,lSCkBQYXlDASpeGIqQM4c2spFI6qvPFP,false,true
.gitattributes,Ugj5GljpJXM0paEI9BLYbZ4HyqsT0Hkn,false,false
```
<!-- version-rows:end -->
