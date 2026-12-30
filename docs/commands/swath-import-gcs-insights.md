# swath import gcs-insights

`swath import gcs-insights` converts one bucket's rows of a Google Cloud Storage Insights dataset into a Swath
dataset of the bucket, without listing the bucket. Experimental: its flags and output may change.

## Synopsis

<!-- synopsis:begin -->
```text
swath import gcs-insights SOURCE -o OUT [OPTIONS]
```
<!-- synopsis:end -->

## Description

With Storage Intelligence, Cloud Storage can keep a Storage Insights dataset: snapshots of the metadata of many
buckets' objects, read through a linked BigQuery dataset. `swath import gcs-insights` queries the latest snapshot
of one bucket and writes the dataset a listing of the bucket would: the live objects (schema
`swath/gcs-objects/v1`), or with `--all-versions` live and noncurrent generations
(`swath/gcs-generations/v1`). The output and the options every kind shares are described with
[`swath import`](swath-import.md).

## How current the dataset is

The snapshot is usually one to two days old. The dataset is the bucket as the snapshot has it, and the manifest
records the snapshot's time as `source_time` and under `origin`, not as a listing time, and the dataset as
`eventual`: a key that is missing may have been written since.

## Source

SOURCE is `bq://PROJECT.DATASET`, the linked BigQuery dataset, and `--bucket NAME` the bucket. DATASET is the name
BigQuery shows: Google adds a suffix to the name of the Storage Insights configuration. The view
`object_attributes_latest_snapshot_view` is read. A bucket the dataset does not cover fails the import; one it
covers and has no object of gives an empty dataset, by the view `bucket_attributes_latest_snapshot_view`.

## Cost

BigQuery bills an on-demand query by the bytes of the columns it scans, not by the rows it returns, so do not
count on `--prefix` to make an import cheaper. The import runs a small query that finds the snapshot
and counts the bucket's rows, then, if there is a row to import, one that selects the columns the dataset keeps. For a
bucket without a row the second asks whether the dataset covers it. Object metadata and contexts are never read, so
they are not billed.

`--max-bytes-billed` caps them together, 20 GiB unless you set it: each query is given what the one before it
left. BigQuery compares the cap with its upper estimate, made before the query runs, not with the bytes it bills in
the end. A query whose estimate is above the cap is refused, and the import fails, however little it would have
billed. The estimate can be many times the bill, such as over 1 GB for an import that bills under 100 MiB. So set
the cap to at least the estimate, which the refusal gives (`N or higher required`). The report gives `bytes_billed`,
in all and for each query.

## Credentials

The credentials are those of `--gcs-credentials-file` or Application Default Credentials, as `swath list` takes
them for `gs://`. They need the right to run BigQuery jobs in the billing project (`bigquery.jobs.create`, as in
BigQuery Job User) and to read the linked dataset (as BigQuery Data Viewer can). They need no access to the bucket imported.
The jobs run in SOURCE's project unless `--bigquery-billing-project` names another. An option that is BigQuery's own where
`swath list` has one for Cloud Storage starts with `--bigquery-`: `--bigquery-billing-project` is not `--gcs-billing-project`,
and `--bigquery-endpoint-url` does not move the bucket of `--staging`.

## Large buckets

BigQuery refuses to return a sorted result past a size it sets (`responseTooLarge`), and returns a large one slowly.
With `--staging gs://BUCKET/PREFIX` it instead exports the sorted rows as Parquet files, which `swath` imports:

<!-- import-staging:begin -->
```sh
swath import gcs-insights bq://my-project.my_insights --bucket logs --staging gs://my-staging/tmp -o gs://my-inventories/logs
```
<!-- import-staging:end -->

- The files go to a directory of the import's own, `PREFIX/swath-import-ID/`. `swath` deletes them at the end, also after
  a failure or an interruption, once the BigQuery job is stopped. If it cannot, or is killed, they stay: a lifecycle rule
  that deletes objects under PREFIX after a day covers that. In a bucket with hierarchical namespace the empty folder
  remains.
- BigQuery can finish writing a file after its job has ended. `swath` lists the directory again after deleting, and
  deletes what appeared, up to three times. If files remain, the closing line says so and the report has `staging_left`.
  It does not see a file written later still: the lifecycle rule covers that too.
- The bucket must be in the BigQuery dataset's location. The credentials need to create, get, list and delete its objects,
  as Storage Object Admin can.

## Ordering

BigQuery sorts the rows. Read from the query's result they are one stream: its order is checked, a row out of order
fails the import, and `duckdb` is not used. The files of `--staging` are
[put in order as a report's are](swath-import.md#ordering), as with `--mode auto`. They come in key order, so only
`--all-versions` can need `duckdb`: when more files than can be merged form a chain, each sharing some name's
generations with the next.

## What the dataset holds

- The columns of the listing schema hold what `swath list` writes: `md5` and `crc32c` in base64, times to the
  microsecond.
- `content_encoding`, `component_count`, `encryption_type`, `storage_class_changed_at`, `custom_time`,
  `event_based_hold`, `temporary_hold` and `retention_expiration_time` are extra columns after the schema's;
  readers that check the schema ignore them.
- With `--all-versions` a name's generations ascend, as a listing has them, and the live one is last (`is_latest`).
- Soft-deleted objects are never included. The report counts them, and without `--all-versions` the noncurrent
  generations too.
- Object metadata, contexts and the view's other columns are not read. The report names them in
  `dropped_columns`.
- A row without a name, a generation, a size or an update time, a malformed checksum, two live generations of a
  name, two snapshot times or a row of another bucket fail the import.

## Limits

- BigQuery can refuse to sort the rows of a very large bucket (`resourcesExceeded`). Import by `--prefix`, or
  list the bucket.
- Without `--staging`, the sorted rows are read up to 5,000 to a request, 64 requests at once, whatever `--workers` is. A bucket of 5.8
  million objects took
  [39 seconds with 4 CPUs](../internals/measurements.md#gcs-insights-result-pages-read-in-parallel-2026-12-24), 11 of
  them in the queries, and 717 MB of memory at its peak.
- BigQuery limits the bytes of query results a project reads, and the requests a user makes. A request
  refused for either is tried up to nine times, which for the project's limit takes at least two minutes, before the
  import fails. The report's `quota_throttles` counts the requests refused for the project's limit, retried or not,
  and `retries` all the requests repeated. So run one import of a very large bucket at a time in a project.
- Both queries finish before the output is made, so an import they refuse leaves nothing at a new `-o`. One that
  fails later, reading or converting the rows, can leave a local directory without a dataset: run it again with
  `--overwrite`, or remove it.
- An interrupted import starts over when it is run again. Without `--staging` its BigQuery job is not canceled.
- If the snapshot is replaced between the two queries, the import fails; run it again.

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

  A name prefix (logs/): the dataset holds the names that start with it, and the manifest records it as the scope. Do not count on it to lower what BigQuery bills.

- <a id="option-work-dir"></a>[`--work-dir DIR`](#option-work-dir)\
  the local directory for a run's working files, never the dataset

  A listing's lock, journal and spill, or an import's copies of files and spill. A dataset directory holds its own, where swath resume looks for them, so swath list takes this with a bucket -o (GCS, S3 or Azure Blob) alone, and needs it there: swath resume DIR continues the run. swath import, which is not resumed, takes it with any -o, makes a directory of its own there and removes it at the end; its default is the output's workspace, or for a bucket -o the system's temporary directory (TMPDIR). Size it for the spill budget and a reserve.

### GCS Storage Insights

- <a id="option-all-versions"></a>[`--all-versions`](#option-all-versions)\
  live and noncurrent generations (gcs-generations/v1), not the live objects

  Soft-deleted generations are left out with it too.

- <a id="option-bigquery-billing-project"></a>[`--bigquery-billing-project NAME`](#option-bigquery-billing-project)\
  run the BigQuery jobs in this project, which pays (default: SOURCE's)

- <a id="option-bigquery-endpoint-url"></a>[`--bigquery-endpoint-url URL`](#option-bigquery-endpoint-url)\
  the BigQuery API's base URL, in place of Google's

  Such as a private endpoint's: https://HOST/bigquery/v2/. It is sent the credentials' token. It does not move Cloud Storage's, where --staging is.

- <a id="option-bucket"></a>[`--bucket NAME`](#option-bucket)\
  the bucket to import (required)

  Its name alone, without gs://. A Storage Insights dataset can cover many buckets; a Swath dataset holds one.

- <a id="option-ca-bundle"></a>[`--ca-bundle FILE`](#option-ca-bundle)\
  trust the certificates in this PEM file besides the system's

  For a service behind a private certificate authority. S3: default AWS_CA_BUNDLE.

- <a id="option-gcs-credentials-file"></a>[`--gcs-credentials-file FILE`](#option-gcs-credentials-file)\
  a service-account or authorized-user JSON file (default: ADC)

  Without it, Application Default Credentials.

- <a id="option-location"></a>[`--location NAME`](#option-location)\
  the dataset's BigQuery location (default: BigQuery finds it)

- <a id="option-max-bytes-billed"></a>[`--max-bytes-billed SIZE`](#option-max-bytes-billed)\
  fail rather than have BigQuery bill more bytes than this (default `20GiB`)

  It caps the import's queries together, by BigQuery's estimate of each, which can be many times the bill.

- <a id="option-no-verify-ssl"></a>[`--no-verify-ssl`](#option-no-verify-ssl)\
  do not verify the service's TLS certificate (warns)

  For a test endpoint only.

- <a id="option-staging"></a>[`--staging gs://BUCKET/PREFIX`](#option-staging)\
  have BigQuery export the rows as Parquet files under this prefix, and import those: for large buckets

  The files go to a directory of their own, and swath deletes what it finds there afterward. The bucket must be in the dataset's location.

### Performance

- <a id="option-duckdb"></a>[`--duckdb COMMAND`](#option-duckdb)\
  the duckdb command line (1.5 or later) that sorts by range (default `duckdb`)

  With --staging, for exported files that cannot be merged.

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

`swath import gcs-insights` also takes `-v`, `-q`, `--color` and `--log-format` ([swath(1)](swath.md#options)).

## Examples

A bucket's live objects, then a listing of the bucket that starts from the dataset's `cuts.txt`:

<!-- import-bucket:begin -->
```sh
swath import gcs-insights bq://my-project.my_insights --bucket logs -o logs-inventory
swath list gs://logs --seed-from logs-inventory -o logs-listing
```
<!-- import-bucket:end -->

Live and noncurrent generations, with a report:

<!-- import-generations:begin -->
```sh
swath import gcs-insights bq://my-project.my_insights --bucket logs -o logs-versions --all-versions --report import.json
```
<!-- import-generations:end -->

Billed to another project, at most 5 GiB:

<!-- import-billing:begin -->
```sh
swath import gcs-insights bq://my-project.my_insights --bucket logs -o logs-inventory --bigquery-billing-project analytics --max-bytes-billed 5GiB
```
<!-- import-billing:end -->

## See also

[`swath import`](swath-import.md#exit-status) (exit status), [`swath list`](swath-list.md),
[`swath show`](swath-show.md), [The Swath dataset format](../dataset.md)
