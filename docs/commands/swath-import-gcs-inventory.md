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
`swath/gcs-objects/v1`). It does not use BigQuery. The output and the options every kind shares are described with [`swath import`](swath-import.md).

## How current the dataset is

The report describes the bucket at its `snapshotTime`, which can be many hours old. The manifest records it as
`source_time` and under `origin`, not as a listing time, and the dataset as `eventual`: a key that is missing may
have been written since.

## Manifest

MANIFEST is a report's `_manifest.json`:

- `gs://BUCKET/PATH`: its shards must be in the same bucket. Each is copied to `--work-dir`
  [while it is read](swath-import.md#disk-space).
- A local path: its shards must be beside it, under their own names, as regular files. They have colons in them, which Windows does
  not allow in a file name; import from `gs://` there.

The import reads the manifest as Cloud Storage writes it now, with names such as `reportConfig` and `reportNames`.
It refuses the older form with names such as `records_processed`. It also refuses a report in CSV: configure the
report for Parquet.

The report must have the metadata fields `bucket`, `name`, `size`, `updated`, `generation` and `timeDeleted`; the
import fails naming the one that is missing. For any other field the report lacks, a column of the listing schema is
null and an extra column, such as `custom_time`, is [absent](#what-the-dataset-holds).

## Credentials

For `gs://` the credentials are those of `--gcs-credentials-file` or Application Default Credentials, as
`swath list` takes them, or none with `--anonymous`. `--endpoint-url`, `--ca-bundle`, `--no-verify-ssl` and
`--gcs-billing-project` are `swath list`'s too, but `--ca-bundle` does not reach the token requests that Application Default
Credentials make. They need to read the report's objects (as Storage Object Viewer can), and need no access to
the bucket the report is of.

## Ordering

Each shard is normally in key order and holds up to about a million rows, usually with names from the whole bucket. Such
shards overlap and are all [merged](swath-import.md#ordering). By estimate, a report of more than 100 million objects whose
shards span the bucket has too many to merge and needs `duckdb`.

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
- A row without a name, or a number of rows or shards other than the manifest's, fails the import. So does a row of
  another bucket, a live one without a size, generation or update time, or a second live one of a name; with
  `--prefix`, only the rows under it are checked for these.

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

  A name prefix (logs/): the dataset holds the report's names that start with it, and the manifest records it as the scope.

- <a id="option-work-dir"></a>[`--work-dir DIR`](#option-work-dir)\
  the local directory for a run's working files, never the dataset

  A listing's lock, journal and spill, or an import's copies of files and spill. A dataset directory holds its own, where swath resume looks for them, so swath list takes this with a bucket -o (GCS, S3 or Azure Blob) alone, and needs it there: swath resume DIR continues the run. swath import, which is not resumed, takes it with any -o, makes a directory of its own there and removes it at the end; its default is the output's workspace, or for a bucket -o the system's temporary directory (TMPDIR). Size it for the spill budget and a reserve.

### GCS inventory report

- <a id="option-anonymous"></a>[`--anonymous`](#option-anonymous)\
  send no credentials (a public bucket or container)

  Ignores any configured. For S3 it takes the region and the endpoint_url of the profile from the shared config file (\~/.aws/config) and reads nothing else of the AWS files, so a missing profile or a broken file fails nothing. Without it a source with no usable credentials fails (auth) before anything is read.

- <a id="option-ca-bundle"></a>[`--ca-bundle FILE`](#option-ca-bundle)\
  trust the certificates in this PEM file besides the system's

  For a service behind a private certificate authority. S3: default AWS_CA_BUNDLE.

- <a id="option-endpoint-url"></a>[`--endpoint-url URL`](#option-endpoint-url)\
  the service URL in place of the provider's own (emulators, MinIO)

  S3: path-style addressing unless --no-s3-path-style; default AWS_ENDPOINT_URL_S3, else AWS_ENDPOINT_URL, else the profile's endpoint_url. GCS: the JSON API base URL (fake-gcs-server). Azure Blob: the blob service URL, the account then its first path segment (Azurite). User information, a query and a fragment are refused.

- <a id="option-gcs-billing-project"></a>[`--gcs-billing-project NAME`](#option-gcs-billing-project)\
  bill a requester-pays bucket's requests to this project

- <a id="option-gcs-credentials-file"></a>[`--gcs-credentials-file FILE`](#option-gcs-credentials-file)\
  a service-account or authorized-user JSON file (default: ADC)

  Without it, Application Default Credentials.

- <a id="option-no-verify-ssl"></a>[`--no-verify-ssl`](#option-no-verify-ssl)\
  do not verify the service's TLS certificate (warns)

  For a test endpoint only.

### Performance

- <a id="option-duckdb"></a>[`--duckdb COMMAND`](#option-duckdb)\
  the duckdb command line (1.5 or later) that sorts by range (default `duckdb`)

- <a id="option-mode"></a>[`--mode auto|stream|range`](#option-mode)\
  how rows are put in order: auto streams, and sorts by range when it must (default `auto`)

  stream reads the files in parallel and repairs disorder (files that overlap are merged, files out of order sorted in memory); it fails where there is too much of either, which auto then sorts by range. range sorts with duckdb in key ranges.

- <a id="option-part-size"></a>[`--part-size SIZE`](#option-part-size)\
  target size of a Parquet part (default `64MiB`)

  Smaller parts for readers that load whole parts, larger for fewer files on a very large dataset.

- <a id="option-seed-from"></a>[`--seed-from PATH`](#option-seed-from)\
  a previous dataset of the bucket, a local directory, whose key distribution sets the range sort's key ranges

  It is read from the dataset's cuts.txt, or from its key page index when that file is missing or refused. Without --seed-from, swath samples the input.

- <a id="option-workers"></a>[`-j, --workers N`](#option-workers)\
  goroutines reading files, sorting and encoding at once (default: one per CPU)

### Reporting

- <a id="option-report"></a>[`--report FILE`](#option-report)\
  write the run report (JSON) to FILE, or - for stdout, at the end

  Written on success or failure, not when the command line does not parse. Refused before the import (exit 2) where swath list refuses it: a directory, a missing parent, a file of the SOURCE or of the output.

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

A copy of the report's directory, with a JSON account of the import. A real manifest keeps its own name,
`<id>_<time>_manifest.json`; `report_manifest.json` stands in for it here:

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
