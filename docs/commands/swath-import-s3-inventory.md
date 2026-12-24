# swath import s3-inventory

`swath import s3-inventory` converts an AWS S3 Inventory report into a Swath dataset of the bucket, without
listing the bucket. Experimental.

## Synopsis

<!-- synopsis:begin -->
```text
swath import s3-inventory SOURCE -o OUT [OPTIONS]
```
<!-- synopsis:end -->

## Description

S3 Inventory writes a bucket's objects, daily or weekly, as CSV, Parquet or ORC files under a `manifest.json`.
`swath import s3-inventory` reads that report and writes the dataset a listing of the bucket would: the current
objects (schema `swath/s3-objects/v1`), or with `--all-versions` every version and delete marker
(`swath/s3-versions/v1`), sorted by key, in parts, with a `cuts.txt` that `swath list --seed-from` takes. The
output and the options every kind shares are described with [`swath import`](swath-import.md).

## Source

SOURCE is the report's `manifest.json`, or the directory that holds it, local or `s3://BUCKET/PATH`; a local
path must exist, and any other URL is a usage error. A local manifest's data files are found beside it, in
`data/`, or in the `data/` beside its date folder, as S3 lays a report out; a remote report's are each copied
to the scratch directory [while they are read](swath-import.md#disk-space), and checked against the manifest's size
and MD5. An `s3://` SOURCE is read with the credentials and region of `--s3-profile` (as `swath list` takes them),
`--s3-region`, `--anonymous` and `--endpoint-url`; the output's own are the `--output-*` options.

## What the dataset holds

The inventory's fields that the schema has no column for (`is_multipart_uploaded`, `replication_status`,
`encryption_status`, the object lock fields, `intelligent_tiering_access_tier`, `bucket_key_status`,
`intelligent_tiering_reference_date`) are extra columns after the schema's, when the report has them; readers
that check the schema ignore them. Its other columns are dropped and named in the report.

- A current-objects import keeps each key's latest version unless it is a delete marker. A report of all
  versions is needed for `--all-versions`; a version or delete-marker entry without its flags fails it. In
  either mode, an empty `IsLatest` or `IsDeleteMarker` in a report that has the field fails the import, as
  does a Parquet or ORC file without a field its manifest names, or with a field of another type (a size
  that is not an integer, a flag that is not a boolean). A column the manifest does not name is not read.
- `--prefix PREFIX` keeps only the keys that start with PREFIX, in every mode, and the manifest records it as
  the scope. A report configured with a prefix filter holds only its keys, but its `manifest.json` does not
  say so: give the filter as `--prefix` for the dataset to record it.
- Every entry is checked, also one a current-objects import or `--prefix` leaves out, in every mode. A size
  cannot be negative. A CSV report's values must be as S3 writes them: a size in digits within a 64-bit
  integer, a valid time in RFC 3339 with its offset (at most 23:59), a flag `true` or `false`. A CSV record
  over 1 MiB (a line, or the lines of a quoted field) fails the import.
- Keys in a CSV report are percent-decoded once (a literal `+` stays `+`); a malformed escape, a key that is
  not UTF-8, an empty key or one over 1,024 bytes fails the import, as does an entry of another bucket. A key
  listed twice (or a version twice) fails it too: the import never chooses between two entries.
- ETags lose their quotes; an empty one is null. A delete marker's size is null. Times are microseconds, UTC.
  The owner and checksum-type columns are null: a report has no such fields.
- The manifest records the bucket as the source (the whole bucket, or `--prefix`), and the report it came
  from under `origin`. Its `source_time` is the report's creation time (`creationTimestamp`), left out when
  the report has none; a value that is no time in milliseconds fails the import. Its coverage's `consistency` is
  `eventual`: S3 does not promise that a report holds every recent write or delete.
- An empty bucket's report (a manifest that lists no files) gives an empty dataset.

## Ordering

The rows are put in key order in one of two ways (`--mode`):

- **`stream`** reads the files in parallel, encodes them as it reads, and checks the order of every row. Files whose
  key ranges overlap are merged, at most 102 of them. Files out of order are sorted in memory, at most 5 million rows
  merged together. Past either limit the stream mode fails.
- **`range`** routes the rows into key ranges, from a sample or from a previous dataset's `cuts.txt` (`--seed-from`),
  and sorts each with the `duckdb` command line (1.5 or later). The import chooses the number of ranges from the
  report's size.

The default, `auto`, streams, and sorts by range past either limit; anything else wrong with the report fails the
import. `--seed-from` is for `auto` and `range`. ORC reports are read through `duckdb` in every mode, with its `orc`
extension (`INSTALL orc FROM community`).

## Options

<!-- flags:begin -->
### Output

- <a id="option-output"></a>[`-o, --output PATH`](#option-output)\
  the dataset: a local DIR, or a bucket prefix (s3://, gs://, az://)

- <a id="option-overwrite"></a>[`--overwrite`](#option-overwrite)\
  replace a previous dataset in a local -o

- <a id="option-prefix"></a>[`--prefix PREFIX`](#option-prefix)\
  only the keys under PREFIX (default: everything the source holds)

  A key prefix (logs/): the dataset holds the report's keys that start with it, and the manifest records it as the scope. Every entry is checked, also one outside it.

### S3 Inventory

- <a id="option-all-versions"></a>[`--all-versions`](#option-all-versions)\
  every version and delete marker (s3-versions/v1), not the current objects

  Needs a report of all versions (its VersionId, IsLatest and IsDeleteMarker fields). Without it, a key's latest version that is not a delete marker is its row.

- <a id="option-anonymous"></a>[`--anonymous`](#option-anonymous)\
  read an s3:// SOURCE unsigned (a public bucket)

- <a id="option-endpoint-url"></a>[`--endpoint-url URL`](#option-endpoint-url)\
  an S3-compatible endpoint for an s3:// SOURCE (path-style)

  Default: AWS_ENDPOINT_URL_S3, AWS_ENDPOINT_URL or the profile's endpoint_url, as swath list reads them.

- <a id="option-s3-profile"></a>[`--s3-profile NAME`](#option-s3-profile)\
  the shared config profile: its credentials, region and endpoint

  Default: the AWS SDK chain (environment, AWS_PROFILE or default, SSO, web identity, IMDS).

- <a id="option-s3-region"></a>[`--s3-region NAME`](#option-s3-region)\
  the region of an s3:// SOURCE's bucket

  Default: AWS_REGION, AWS_DEFAULT_REGION, the profile's, else us-east-1.

### Output store

- <a id="option-output-azure-sas-token"></a>[`--output-azure-sas-token TOKEN`](#option-output-azure-sas-token)\
  a shared access signature for an Azure -o

- <a id="option-output-endpoint-url"></a>[`--output-endpoint-url URL`](#option-output-endpoint-url)\
  the endpoint of a bucket -o (default: the provider's)

- <a id="option-output-gcs-credentials-file"></a>[`--output-gcs-credentials-file FILE`](#option-output-gcs-credentials-file)\
  credentials for a GCS -o (default: Application Default Credentials)

- <a id="option-output-s3-profile"></a>[`--output-s3-profile NAME`](#option-output-s3-profile)\
  the shared config profile an S3 -o takes credentials (and region) from

- <a id="option-output-s3-region"></a>[`--output-s3-region NAME`](#option-output-s3-region)\
  the region of an S3 -o

### Performance

- <a id="option-duckdb"></a>[`--duckdb COMMAND`](#option-duckdb)\
  the duckdb command line (1.5 or later) that sorts by range (default `duckdb`)

  It also reads ORC, with its orc extension.

- <a id="option-mode"></a>[`--mode auto|stream|range`](#option-mode)\
  how rows are put in order: auto streams, and sorts by range when it must (default `auto`)

  stream reads the files in parallel and repairs disorder (files that overlap are merged, files out of order sorted in memory); it fails where there is too much of either, which auto then sorts by range. range sorts with duckdb in key ranges. ORC is read through duckdb in every mode.

- <a id="option-part-size"></a>[`--part-size SIZE`](#option-part-size)\
  the encoded size a part is cut at (default `64MiB`)

- <a id="option-scratch"></a>[`--scratch DIR`](#option-scratch)\
  where temporary files go (default: in the output's workspace, or the system's for a bucket -o)

- <a id="option-seed-from"></a>[`--seed-from PATH`](#option-seed-from)\
  the range sort's key ranges from a dataset of the bucket (its cuts.txt), not a sample

- <a id="option-workers"></a>[`-j, --workers N`](#option-workers)\
  goroutines reading, sorting and encoding at once (default: one per CPU)

### Reporting

- <a id="option-report"></a>[`--report FILE`](#option-report)\
  write the import's JSON report to FILE (- for stdout)

<!-- flags:end -->

`swath import s3-inventory` also takes `-v`, `-q`, `--color` and `--log-format` ([swath(1)](swath.md#options)).

## Examples

An S3 Inventory report on local disk:

<!-- import-report:begin -->
```sh
swath import s3-inventory ./inventory/2026-12-01T01-00Z -o bucket-inventory
```
<!-- import-report:end -->

A report of all versions in the bucket that wrote it, then a listing of the bucket that starts from the
dataset's `cuts.txt`:

<!-- import-s3:begin -->
```sh
swath import s3-inventory s3://logs-inventory/logs/config/2026-12-01T01-00Z/manifest.json -o bucket-inventory --all-versions --report import.json
swath list s3://logs --seed-from bucket-inventory -o logs-listing
```
<!-- import-s3:end -->

## See also

[`swath import`](swath-import.md#exit-status) (exit status), [`swath list`](swath-list.md),
[`swath show`](swath-show.md), [The Swath dataset format](../dataset.md)
