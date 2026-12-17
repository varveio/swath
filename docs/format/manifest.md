# Manifest and publication

The manifest identifies the schema and the rows in a committed listing or selected snapshot.
For the source, scope and coverage of those rows, read `extensions.swath` in [Listing metadata](swath-metadata.md).

## What is in a dataset
<a id="what-a-swath-dataset-is"></a>

Swath publishes the initial `manifest.json` after every part is in place. Until that commit there is
no dataset. After it, the dataset is exactly the rows its selected manifest's entries select; other
files under the root are not part of it. A part on its own is a readable Parquet file, but it does
not show that a dataset exists, is complete or was published.

The initial manifest declares `format` `seekparquet`, `format_version` 0 and `draft_revision` 1.
SeekParquet fixed draft revision 1 at `go/v0.2.0` and draft revision 2 at `go/v0.4.0`.
See the [pinned format specification](https://github.com/varveio/seekparquet/blob/go/v0.4.0/spec/format-1.md)
and the separate [Go dependency pin](../internals/dependencies.md).

### Select the local manifest

1. If `CURRENT` is absent, open `manifest.json`, including for older listings.
2. If `CURRENT` exists, SeekParquet SNAPSHOT-2 requires 64 lowercase hexadecimal digits followed by
   one line feed (`\n`). Refuse a path that resolves to a directory or another non-regular file.
   Swath's `OpenDir`, `swath show` and `swath du --from-dataset` also refuse a symbolic link,
   including a dangling one. Open `manifests/<sha256>.json` and check that the SHA-256 of its
   bytes equals those digits.
3. A malformed `CURRENT`, a missing snapshot, a mismatched digest, or a failure to read `CURRENT`
   stops the reader without falling back to `manifest.json`. The Go reader's `Open` and `OpenDir`,
   `swath show` and `swath du --from-dataset` follow this selection rule.

### Read the selected entries

Read `parts` in manifest order. A listing writes at most 100,000 parts, `data/part-00000.parquet`
upward locally; a refreshed snapshot may have more entries. Every part has every column of its schema.
Swath writes a SHA-256 for every physical file, including when the format permits omission. Each Swath entry gives the path, row count (`rows`), file size (`bytes`), first and last key
(`min_key_base64` and `max_key_base64`, canonical standard base64), and SHA-256 of the file (`sha256`).
Compare decoded keys in unsigned byte order. Rows are in key order within each part, and every part
starts after the previous part's last key. A committed manifest with an empty parts list represents zero rows.

SeekParquet part paths are literal, root-relative, slash-separated names. Reject an empty segment,
`.`, `..`, a leading slash, backslash, U+0000–001F or U+007F. Do not URL-decode or normalize a
part path. For snapshot adoption, SNAPSHOT-1 reserves `CURRENT`, `manifest.json` and the `manifests/`
namespace. Swath also rejects case-folded spellings of those first path segments.

A selected manifest can be draft revision 1 or 2. In revision 2 a sliced entry carries both
`first_row` and `file_rows`. Read `rows` rows starting at the zero-based `first_row`.
Require `first_row >= 0`, `rows > 0` and `first_row + rows <= file_rows`.
SeekParquet permits slices only at revision 2. With neither field, read the whole file. Refuse an entry with only one.
The key bounds describe the selected rows. The byte size, digest and `file_rows` describe the whole file.
Repeated references to one path must all carry range fields, agree on these whole-file facts, and select
nonoverlapping rows in increasing file order. A slice must not divide an equal-key group.

For example, renaming `f/old` to `f/new` and refreshing `f/` can leave two slices of the original
part with patch rows between them. Reading those files in full brings back `f/old`.
Use a [snapshot-aware reader](../../reader/README.md#the-inventory-view) for refreshed data.
A glob over `data/` works only for a committed local listing in its original layout with no
`CURRENT`, at least one part, and exactly the matching files named in the manifest. Even one stray
Parquet file contributes extra rows. An empty manifest needs no file scan.

Schema validation checks the key declaration, each distinct file's footer, and selected key pages and
indexes, including entry bounds and slice boundaries.
Verifying a copy also requires checking the selected manifest and hashing its physical files.
See the [identification and validation tables and footer stamps](../dataset.md#reference-the-swath-dataset-profile).

### Other local files

- `run.json` records the attempt after the commit. Readers can open the dataset without the
  [run report](../reference/run-report.md).
- `cuts.txt` follows the report and can seed a repeat listing of the same bucket. Local listings,
  Azure hierarchical namespaces, S3 folder walks (the default on Cloudflare R2) and Vercel Blob do
  not produce it. See [`--seed-from`](../commands/swath-list.md#option-seed-from).
- `error.json` records an attempt that failed to commit. A committed dataset has none, a partial one
  included, except beside a dataset that an `--overwrite` run failed to replace, where it is that run's outcome.
- `.swath/` holds the private lock, journal, unpublished parts, spill and `progress.json`. Readers
  ignore it. A [resumable run](../resume-and-refresh.md#resume-an-interrupted-run) uses that workspace.

A local refresh preserves `manifest.json`. Immutable snapshots live under `manifests/<sha256>.json`
and patch parts under `patches/<sha256>.parquet`. Selection changes atomically. A rollback to the
initial snapshot installs its manifest bytes under their digest before selecting it. Clearing
`CURRENT` selects `manifest.json` again. Pruning preserves the initial and selected manifests and
their referenced files, and removes leftover `.CURRENT.*.tmp` files in the root.
Replacing a dataset with `--overwrite` removes `CURRENT`, `manifests/` and `patches/`.
For the Go calls, see the [refresh](../go/refresh-a-prefix.md#refresh-part-of-a-saved-listing) and
[pruning rules](../go/snapshot-rules.md#prune-a-listings-snapshots).

## A dataset in a bucket
<a id="what-appears-in-the-bucket-and-when"></a>

Swath uploads parts as they close under `PREFIX/data/RUN/ATTEMPT/part-NNNNN.parquet`. RUN is a UUID
shared by the run and its resumes. ATTEMPT identifies one invocation. Ordinals are dense and in key
order even when the parts span several attempts. Upload time counts toward wall time.

Only creation of `PREFIX/manifest.json` commits the dataset. A reader that finds no manifest must not read the parts.
Take the parts from the manifest's `parts[].path`, never from a listing of `data/`: parts are
uploaded as they close, before the commit, and `data/` can also hold parts no manifest names (those of a run
abandoned before its commit, or an upload whose outcome the run could not learn).

Use a fresh, dated destination prefix for each listing. Locate the newest committed listing by its manifest.
An existing manifest, `--overwrite` or overlap with the source is refused before listing (exit 2).

One work directory's lock excludes a second runner. With separate work directories, only one writer
can create the manifest. A writer that loses that race exits 1 (`lost_race`) and deletes its parts. Swath never replaces the committed manifest.

Only the committing writer creates `run.json` and, for eligible sources, `cuts.txt` after the commit,
each only if absent. An object already at either name, which no run of this dataset wrote, is left as it is, and for the cut file the
run warns that it did not write its own: do not seed from that object.

For bucket addresses, destination credentials and the local work directory, see
[Writing to a bucket](../guide/write-to-a-bucket.md#writing-to-a-bucket). The
[publication and cleanup protocol](../internals/durability.md#a-dataset-in-a-bucket) defines recovery.
