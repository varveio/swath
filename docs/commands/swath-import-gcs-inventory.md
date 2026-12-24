# swath import gcs-inventory

`swath import gcs-inventory` converts a Google Cloud Storage inventory report into a Swath dataset of the bucket,
without listing the bucket. Experimental: its flags and output may change.

## Synopsis

<!-- synopsis:begin -->
```text
swath import gcs-inventory MANIFEST -o OUT [OPTIONS]
```
<!-- synopsis:end -->

## Description

A Storage Insights inventory report configuration has Cloud Storage write a bucket's object metadata, daily or
weekly, as Parquet files (the report's shards) and a manifest that names them. `swath import gcs-inventory` reads
one such report and writes the dataset a listing of the bucket would: the live objects (schema
`swath/gcs-objects/v1`), sorted by key, with a `cuts.txt` that `swath list --seed-from` takes. It does not use
BigQuery. The output and the options every kind shares are described with [`swath import`](swath-import.md).

## How current the dataset is

The report describes the bucket at its `snapshotTime`, which can be many hours old. The manifest records it as
`source_time` and under `origin`, not as a listing time, and the dataset as `eventual`: a key that is missing may
have been written since.

## Manifest

MANIFEST is a report's `_manifest.json`:

- `gs://BUCKET/PATH`: its shards must be in the same bucket. Each is copied to `--scratch`
  [while it is read](swath-import.md#disk-space).
- A local path: its shards must be beside it, under their own names. They have colons in them, which Windows does
  not allow in a file name; import from `gs://` there.

The import reads the manifest as Cloud Storage writes it now, with names such as `reportConfig` and `reportNames`.
It refuses the older form with names such as `records_processed`. It also refuses a report in CSV: configure the
report for Parquet.

The report must have the metadata fields `bucket`, `name`, `size`, `updated`, `generation` and `timeDeleted`; the
import fails naming the one that is missing. A column of any other field the report lacks is null.

## Credentials

For `gs://` the credentials are those of `--gcs-credentials-file` or Application Default Credentials, as
`swath list` takes them. They need to read the report's objects (as Storage Object Viewer can), and need no access to
the bucket the report is of.

## Ordering

Each shard is in key order and holds up to about a million rows, with names from the whole bucket. The import merges
the shards as it reads them and checks the order of every row. Two kinds of report need the `duckdb` command line
(`--duckdb`, 1.5 or later), which sorts them in key ranges and spills to `--scratch`:

- one with more than 102 shards that overlap, which is about 100 million objects;
- one with a shard out of order, unless the shards it is merged with hold 5 million rows or fewer. Those are sorted in
  memory.

`--mode` and `--seed-from` choose the way as they do for [`s3-inventory`](swath-import-s3-inventory.md#ordering).
The `--report` file says which way was taken (`mode_used`, `stream` or `range`) and why (`fallback_reason`).

## What the dataset holds

- The columns of the listing schema hold what `swath list` writes.
- `content_encoding`, `component_count`, `encryption_type`, `storage_class_changed_at`, `custom_time`,
  `event_based_hold`, `temporary_hold` and `retention_expiration_time` are extra columns after the schema's, each when
  the report has its field; readers that check the schema ignore them.
- The report's other fields, such as `project` and `location`, are left out. The `--report` file names them in
  `dropped_columns`.
- A row with a `timeDeleted` is a noncurrent generation. It is left out, and counted in the `--report` file. There
  is no `--all-versions`: it has not been verified that a report on a bucket with object versioning lists every
  noncurrent generation.
- `--prefix PREFIX` keeps only the names that start with PREFIX, and the manifest records it as the scope.
- A row without a name, or a number of rows or shards other than the manifest's, fails the import. So does a row of
  another bucket, a live one without a size, generation or update time, or a second live one of a name; with
  `--prefix`, only the rows under it are checked for these.

## Options

<!-- flags:begin -->
### Output

- <a id="option-output"></a>[`-o, --output PATH`](#option-output)\
  the dataset: a local DIR, or a bucket prefix (s3://, gs://, az://)

- <a id="option-overwrite"></a>[`--overwrite`](#option-overwrite)\
  replace a previous dataset in a local -o

- <a id="option-prefix"></a>[`--prefix PREFIX`](#option-prefix)\
  only the keys under PREFIX (default: everything the source holds)

  A name prefix (logs/): the dataset holds the report's names that start with it, and the manifest records it as the scope.

### GCS inventory report

- <a id="option-gcs-credentials-file"></a>[`--gcs-credentials-file FILE`](#option-gcs-credentials-file)\
  a service-account or authorized-user JSON file (default: ADC)

  For a gs:// MANIFEST. Without it, Application Default Credentials.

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

- <a id="option-mode"></a>[`--mode auto|stream|range`](#option-mode)\
  how rows are put in order: auto streams, and sorts by range when it must (default `auto`)

  stream reads the files in parallel and repairs disorder (files that overlap are merged, files out of order sorted in memory); it fails where there is too much of either, which auto then sorts by range. range sorts with duckdb in key ranges.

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

`swath import gcs-inventory` also takes `-v`, `-q`, `--color` and `--log-format` ([swath(1)](swath.md#options)).

## Examples

A report in a bucket, then a listing of the bucket it is of, starting from the dataset's `cuts.txt`:

<!-- import-bucket:begin -->
```sh
swath import gcs-inventory gs://logs-reports/daily/report_manifest.json -o logs-inventory
swath list gs://logs --seed-from logs-inventory -o logs-listing
```
<!-- import-bucket:end -->

A copy of the report's directory, with a JSON account of the import:

<!-- import-local:begin -->
```sh
gcloud storage cp 'gs://logs-reports/daily/*' report/
swath import gcs-inventory ./report/report_manifest.json -o logs-inventory --report import.json
```
<!-- import-local:end -->

## See also

[`swath import`](swath-import.md#exit-status) (exit status), [`swath import gcs-insights`](swath-import-gcs-insights.md)
(from BigQuery), [`swath list`](swath-list.md), [`swath show`](swath-show.md),
[The Swath dataset format](../dataset.md)
