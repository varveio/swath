# swath import

`swath import` converts an AWS S3 Inventory report into a Swath dataset, without listing the bucket.
Experimental.

## Synopsis

<!-- synopsis:begin -->
```text
swath import SOURCE -o OUT [OPTIONS]
```
<!-- synopsis:end -->

## Description

`swath import` reads an S3 Inventory report and writes the dataset a listing of the bucket would: the
current objects (schema `swath/s3-objects/v1`), or with `--all-versions` every version and delete marker
(`swath/s3-versions/v1`), sorted by key, in parts, with a `cuts.txt` that `swath list --seed-from` takes.
It does not list the bucket.

SOURCE is the report's `manifest.json`, or the directory that holds it, local or `s3://BUCKET/PATH`
([Reports](#reports)). Every entry is checked ([What the dataset holds](#what-the-dataset-holds)). The rows
are put in key order as the files are read, or sorted with the `duckdb` command line
([Row order](#row-order)). The output is a local directory or a bucket prefix
([Destinations](#destinations)).

## Options

<!-- flags:begin -->
### Output

- <a id="option-all-versions"></a>[`--all-versions`](#option-all-versions)\
  every version and delete marker (s3-versions/v1), not the current objects

  Needs a report of all versions (its VersionId, IsLatest and IsDeleteMarker fields). Without it, a key's latest version that is not a delete marker is its row.

- <a id="option-output"></a>[`-o, --output PATH`](#option-output)\
  the dataset: a local DIR, or a bucket prefix (s3://, gs://, az://)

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

- <a id="option-overwrite"></a>[`--overwrite`](#option-overwrite)\
  replace a previous dataset in a local -o

- <a id="option-prefix"></a>[`--prefix PREFIX`](#option-prefix)\
  the report configuration's prefix filter: the dataset's scope

  The manifest does not record it. Every key must start with it, or the import fails; without it the dataset covers the whole bucket.

### Object stores

- <a id="option-anonymous"></a>[`--anonymous`](#option-anonymous)\
  read an s3:// SOURCE unsigned (a public bucket)

- <a id="option-endpoint-url"></a>[`--endpoint-url URL`](#option-endpoint-url)\
  an S3-compatible endpoint for an s3:// SOURCE (path-style)

- <a id="option-s3-region"></a>[`--s3-region NAME`](#option-s3-region)\
  the region of an s3:// SOURCE's bucket (default: us-east-1)

### Performance

- <a id="option-buckets"></a>[`--buckets N`](#option-buckets)\
  the range mode's key ranges (default: by the report's size, at least 16)

- <a id="option-duckdb"></a>[`--duckdb COMMAND`](#option-duckdb)\
  the duckdb command line (1.5 or later) the range, direct and ORC paths run (default `duckdb`)

- <a id="option-mode"></a>[`--mode auto|stream|range|direct`](#option-mode)\
  how rows are put in order: auto streams, and sorts by range when it must (default `auto`)

  stream reads every file at once and repairs local disorder (a file out of order, files overlapping at a seam); it fails where disorder is widespread, which auto then sorts by range. range sorts with duckdb in key ranges, direct in one sort. ORC is read through duckdb in every mode.

- <a id="option-part-size"></a>[`--part-size SIZE`](#option-part-size)\
  the encoded size a part is cut at (default `64MiB`)

- <a id="option-scratch"></a>[`--scratch DIR`](#option-scratch)\
  where staged files and sort spill go (default: in the output's workspace, or the system's for a bucket -o)

- <a id="option-seed-from"></a>[`--seed-from PATH`](#option-seed-from)\
  the range mode's key ranges from a dataset of the bucket (its cuts.txt), not a sample

- <a id="option-workers"></a>[`-j, --workers N`](#option-workers)\
  files read, runs encoded and duckdb threads at once (default: one per CPU)

### Reporting

- <a id="option-report"></a>[`--report FILE`](#option-report)\
  write the import's JSON report to FILE (- for stdout)

<!-- flags:end -->

`swath import` also takes `-v`, `-q`, `--color` and `--log-format` ([swath(1)](swath.md#options)).

## Reports

S3 Inventory writes a bucket's objects, daily or weekly, as CSV, Parquet or ORC files under a `manifest.json`.
A local manifest's data files are found beside it, in `data/`, or in the `data/` beside its date folder, as
S3 lays a report out. A remote report's files are copied to the scratch directory first, each checked
against the manifest's size and MD5.

The inventory's fields that the schema has no column for (`is_multipart_uploaded`, `replication_status`,
`encryption_status`, the object lock fields, `intelligent_tiering_access_tier`, `bucket_key_status`,
`intelligent_tiering_reference_date`) are extra columns after the schema's, when the report has them;
readers that check the schema ignore them. Its other columns are dropped and named in the report.

## What the dataset holds

- A current-objects import keeps each key's latest version unless it is a delete marker. A report of all
  versions is needed for `--all-versions`; a version or delete-marker entry without its flags fails it. In
  either mode, an empty `IsLatest` or `IsDeleteMarker` in a report that has the field fails the import.
- Every entry is checked, also one a current-objects import leaves out, in every mode. A CSV report's values
  must be as S3 writes them: a size in digits within a 64-bit integer, a valid time in RFC 3339 with its
  offset, a flag `true` or `false`.
- Keys in a CSV report are percent-decoded once (a literal `+` stays `+`); a malformed escape, a key that is
  not UTF-8, an empty key or one over 1,024 bytes fails the import, as does an entry of another bucket. A key
  listed twice (or a version twice) fails it too: the import never chooses between two entries.
- ETags lose their quotes; an empty one is null. A delete marker's size is null. Times are microseconds, UTC.
  The owner and checksum-type columns are null: a report has no such fields.
- The manifest records the bucket as the source, complete for its scope (the whole bucket, or `--prefix`),
  with no listing time, and the report it came from under `origin` ([The dataset format](../dataset.md#the-swath-extension)).
  The report is as of its creation time; S3 does not promise it is a point-in-time snapshot.
- An empty bucket's report (a manifest that lists no files) gives an empty dataset.

## Row order

The rows are put in key order in one of three ways (`--mode`). The stream mode reads every file at once and
encodes it as it reads, checking the order of every row; a file out of order is sorted in memory, and files
whose key ranges overlap are merged. Where the disorder is too widespread to repair locally, the stream mode
fails and the default mode, `auto`, sorts by range instead: the range mode routes the rows into key ranges,
from a sample or from a previous dataset's `cuts.txt` (`--seed-from`), and sorts each with the `duckdb`
command line (1.5 or later). The direct mode sorts in one piece. ORC reports are read through `duckdb` in
every mode, with its `orc` extension (`INSTALL orc FROM community`).

## Destinations

A local directory is owned as `swath list -o` owns it: a previous dataset is replaced only with
`--overwrite`, and stays readable until the new one commits; `--overwrite` also replaces what an
interrupted import left. In a bucket prefix the dataset is committed only if no manifest is there.

## Examples

An S3 Inventory report on local disk:

<!-- import-report:begin -->
```sh
swath import ./inventory/2026-12-01T01-00Z -o bucket-inventory
```
<!-- import-report:end -->

A report of all versions in the bucket that wrote it, then a listing of the bucket that starts from the
dataset's `cuts.txt`:

<!-- import-s3:begin -->
```sh
swath import s3://logs-inventory/logs/config/2026-12-01T01-00Z/manifest.json -o bucket-inventory --all-versions --report import.json
swath list s3://logs --seed-from bucket-inventory -o logs-listing
```
<!-- import-s3:end -->

## Exit status

0 when the dataset is committed; 1 when the import failed; 2 for a usage error.

An import that fails before it commits leaves no dataset at the destination: what it staged, spooled or
encoded is removed, and a dataset it was to replace is left as it was. The `--report` file is written last,
after the commit, and also when the import fails. So a failed import can still write its report, and a
report that cannot be written exits 1 though the dataset is committed.

## See also

[`swath list`](swath-list.md), [`swath show`](swath-show.md), [The Swath dataset format](../dataset.md)
