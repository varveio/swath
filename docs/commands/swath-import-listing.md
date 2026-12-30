# swath import listing

`swath import listing` converts a listing another tool made, of a source Swath does not list, into a Swath dataset.
Experimental: its flags, its input and its output may change.

## Synopsis

<!-- synopsis:begin -->
```text
swath import listing FILE -o OUT [OPTIONS]
```
<!-- synopsis:end -->

## Description

Many sources have paths, and often sizes and times, but no provider in Swath: a web mirror, a package's contents, an
archive's members. Write what you know of them as Parquet, one row per entry, and `swath import listing` makes
the dataset: rows checked and sorted by path, in schema
[`swath/external-entries/v1`](../format/schemas.md#external-entries), with a manifest. `swath show`,
`swath du --from-dataset` and any Parquet reader read it. The output and the options every kind shares are described
with [`swath import`](swath-import.md).

For a source Swath lists itself (`s3://`, a local directory), use [`swath list`](swath-list.md): `--source-uri`
refuses those addresses.

## File

FILE is a local Parquet file, or a directory whose `.parquet` files are one listing and have the same columns. A `.parquet`
file in a subdirectory is refused: put the files in one directory. Anything else in the directory is left out,
with a warning on stderr and its name under `skipped` in the `--report` file. So is a subdirectory whose name starts with `_`
or `.`, whatever it holds, such as a Delta table's `_delta_log`, or that is a dataset, such as an earlier import's. The `-o` directory can be in it, and is not read. The columns are found by name, in any order:

| Column | Type | If absent or null |
|---|---|---|
| `key` | string or binary, at most 65,536 bytes | refused: every row needs one |
| `size` | integer | unknown |
| `last_modified` | timestamp, or a date, read as its midnight in UTC | unknown |
| `kind` | string: `file`, `dir`, `symlink`, `hardlink` or `other` | `dir` for a key that ends in `/`, else `file` |
| `link_target` | string or binary, at most 4,096 bytes | refused for a `symlink` or `hardlink`; any other kind must have none |

**Keys must be UTF-8**, though the schema can hold any bytes: a listing with a name in another encoding is refused, so
convert or leave out such names first. A key is a path relative to the source: `/` between names, none in front, and no
empty, `.` or `..` name. A directory's key ends in `/` and no other does. Directories need no rows: a
dataset without them has the same files.

Any other column is an **extra column**, kept under its own name when it holds strings, binary, integers, timestamps,
dates or booleans. A date becomes the timestamp of its midnight in UTC. A string or binary value can have 1 MiB. A column
of another type (a float, a decimal, a list, a UUID or other fixed-length binary) is left out, and the `--report` file
names it in `dropped_columns`: cast it to a string or an integer to keep it. So is one whose name a dataset does not
hold: empty, `-`, `bucket_id` in any case, or with a comma or a control character.

The table's names are matched as they are spelled. Two columns that differ only in case, or one that differs so from a
name in the table (`Size`), fail the import.

A timestamp column without a time zone, as pandas writes one by default, is read as UTC: convert local times first.

A path to FILE, or to a file in the directory, cannot contain `*`, `?` or `[`, which `duckdb` reads as a pattern.

DuckDB can make such a file from anything it reads, here a CSV with a path, a size and a checksum:

<!-- example: from-csv -->
```sh
duckdb -c "COPY (SELECT path AS key, bytes AS size, sha256 FROM 'mirror.csv') TO 'mirror.parquet'"
```

## Hard links

A `hardlink` row is another name of a file that has its own row: `link_target` is that row's key, a path as
every key is, and the import records its `size` as 0, as a tar archive does. So a sum of `size` counts the bytes once. A total of a directory that
holds only the link does not include them. The import does not check that the target has a row. The `--report` file
counts the links it kept, `symlinks` and `hardlinks` under `counts`.

## How current the dataset is

Swath did not see the source, so the manifest has no listing time. `--listed-at` records when the source was listed (any
[TIME](swath.md#times); a date is its start in UTC), as `source_time` with the basis `stated`; without it the time is unknown. The dataset is recorded as `eventual`: a key
that is missing may exist. `--partial` records a listing known to lack entries, and the dataset is then not complete: the import exits 3, as a listing that lacks entries does.

## Ordering

Rows need not be in order: [`swath import`](swath-import.md#ordering) sorts what is not, and has the limits past which
that takes the `duckdb` command line, `--mode` and what the `--report` file says of the way taken.

## What the dataset does not do

[`refresh`](../resume-and-refresh.md) refuses it because refreshing reads the source again, which Swath cannot.
The Go inventory view (`reader/view`) reads it as a tree inventory (`Lookup`, `Page`, `Walk`, `Scan` and `Summarize`),
preserving hard links (`listing.KindHardlink`, zero logical bytes) and implicit parent folders; because the manifest
records eventual consistency, the view never proves a missing key absent or marks a walk or summary complete.
`swath du --from-dataset` totals the whole of it, by directory with `-d`, and takes no SOURCE below `--source-uri`'s
address.

A key that repeats, or a row that breaks a rule above, fails the import, which then leaves no dataset. Rows outside
`--prefix` are not checked, but for an empty key.

## Options

<!-- flags:begin -->
### Output

- <a id="option-output"></a>[`-o, --output PATH`](#option-output)\
  the dataset: a local DIR, or a bucket prefix (s3://, gs://, az://)

- <a id="option-output-azure-sas-token"></a>[`--output-azure-sas-token TOKEN`](#option-output-azure-sas-token)\
  a shared access signature for an Azure -o; never recorded

  Default: Entra ID (DefaultAzureCredential). The destination's own: the source's SAS, key and --anonymous never apply to it.

- <a id="option-output-endpoint-url"></a>[`--output-endpoint-url URL`](#option-output-endpoint-url)\
  the endpoint of a bucket -o (default: the provider's)

  GCS's JSON API base, an S3-compatible endpoint URL, or an Azure blob service base. GCS: as the SDK takes it (https://storage.googleapis.com/storage/v1/). S3: addressed path-style; AWS_ENDPOINT_URL and AWS_ENDPOINT_URL_S3 are never applied to the destination. Azure: the account is its first path segment, as for an emulator (http://127.0.0.1:10000 serves ENDPOINT/ACCOUNT/CONTAINER).

- <a id="option-output-gcs-credentials-file"></a>[`--output-gcs-credentials-file FILE`](#option-output-gcs-credentials-file)\
  credentials for a GCS -o (default: Application Default Credentials)

  A service account key or authorized-user JSON, with the read-write scope. The destination's own: the source's credentials and --anonymous never apply to it.

- <a id="option-output-s3-profile"></a>[`--output-s3-profile NAME`](#option-output-s3-profile)\
  the shared config profile an S3 -o takes credentials (and region) from

  Default: the AWS SDK chain (environment, AWS_PROFILE or default, SSO, web identity, IMDS). The destination's own: the source's credentials and --anonymous never apply to it, and its requests are always signed.

- <a id="option-output-s3-region"></a>[`--output-s3-region NAME`](#option-output-s3-region)\
  the region of an S3 -o

  Default: AWS_REGION, AWS_DEFAULT_REGION, the --output-s3-profile's, else us-east-1.

- <a id="option-overwrite"></a>[`--overwrite`](#option-overwrite)\
  replace a previous dataset in a local -o

- <a id="option-prefix"></a>[`--prefix PREFIX`](#option-prefix)\
  only the keys under PREFIX (default: everything the source holds)

  A path prefix (docs/): the dataset holds the paths that start with it, and the manifest records it as the scope.

- <a id="option-work-dir"></a>[`--work-dir DIR`](#option-work-dir)\
  the local directory for a run's working files, never the dataset

  A listing's lock, journal and spill, or an import's copies of files and spill. A dataset directory holds its own, where swath resume looks for them, so swath list takes this with a bucket -o (GCS, S3 or Azure Blob) alone, and needs it there: swath resume DIR continues the run. swath import, which is not resumed, takes it with any -o, makes a directory of its own there and removes it at the end; its default is the output's workspace, or for a bucket -o the system's temporary directory (TMPDIR). Size it for the spill budget and a reserve.

### Listing

- <a id="option-listed-at"></a>[`--listed-at TIME`](#option-listed-at)\
  when the source was listed (default: not recorded)

  An RFC 3339 time (2026-12-01T12:00:00Z), a date, which is its start in UTC, or now-DURATION (now-2h).

- <a id="option-partial"></a>[`--partial`](#option-partial)\
  record that the listing is known to lack entries of the source

- <a id="option-source-uri"></a>[`--source-uri URI`](#option-source-uri)\
  what was listed, which the manifest records (required)

  An address with a scheme, such as https://example.org/pub/. swath does not read it.

### Performance

- <a id="option-duckdb"></a>[`--duckdb COMMAND`](#option-duckdb)\
  the duckdb command line (1.5 or later) that sorts by range (default `duckdb`)

- <a id="option-mode"></a>[`--mode auto|stream|range`](#option-mode)\
  how rows are put in order: auto streams, and sorts by range when it must (default `auto`)

  stream reads the files in parallel and repairs disorder (files that overlap are merged, files out of order sorted in memory); it fails where there is too much of either, which auto then sorts by range. range sorts with duckdb in key ranges.

- <a id="option-part-size"></a>[`--part-size SIZE`](#option-part-size)\
  target size of a Parquet part (default `64MiB`)

  Smaller parts for readers that load whole parts, larger for fewer files on a very large dataset.

- <a id="option-workers"></a>[`-j, --workers N`](#option-workers)\
  goroutines reading files, sorting and encoding at once (default: one per CPU)

### Reporting

- <a id="option-report"></a>[`--report FILE`](#option-report)\
  write the run report (JSON) to FILE, or - for stdout, at the end

  Written on success or failure, not when the command line does not parse. Refused before the import (exit 2) where swath list refuses it: a directory, a missing parent, a file of the SOURCE or of the output.

<!-- flags:end -->

`swath import listing` also takes `-v`, `-q`, `--color` and `--log-format` ([swath(1)](swath.md#options)).

## Examples

A listing in one file:

<!-- import-file:begin -->
```sh
swath import listing mirror.parquet --source-uri https://example.org/pub/ -o mirror-inventory
```
<!-- import-file:end -->

A listing in several, with the time it was made and a JSON account of the import:

<!-- import-directory:begin -->
```sh
swath import listing ./parts --source-uri https://example.org/pub/ --listed-at 2026-12-01T00:00:00Z -o mirror-inventory --report import.json
```
<!-- import-directory:end -->

## See also

[`swath import`](swath-import.md#exit-status) (exit status), [`swath list`](swath-list.md),
[`swath du`](swath-du.md), [`swath show`](swath-show.md), [The Swath dataset format](../dataset.md)
