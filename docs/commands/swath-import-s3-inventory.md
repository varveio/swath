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
(`swath/s3-versions/v1`). The output and the options every kind shares are described with
[`swath import`](swath-import.md).

## Source

SOURCE is the report's `manifest.json`, or the directory that holds it, local or `s3://BUCKET/PATH`; a local
path must exist, and any other URL is a usage error. A local manifest's data files are found beside it, in
`data/`, or in the `data/` beside its date folder, as S3 lays a report out; a remote report's are each copied
to the scratch directory [while they are read](swath-import.md#disk-space). A data file, local or copied, whose size or
MD5 is not the manifest's fails the import. An `s3://` SOURCE is reached as `swath list` reaches one, by the same
options and AWS settings: credentials, region, endpoint and certificates. The output's own are the `--output-*` options.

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
- A report configured with a prefix filter holds only its keys, but its `manifest.json` does not say so: give the
  filter as `--prefix` for the dataset to record it as its scope.
- Every entry is checked, also one a current-objects import or `--prefix` leaves out, in every mode. A size
  cannot be negative. A CSV report's values must be as S3 writes them: a size in digits within a 64-bit
  integer, a valid time in RFC 3339 with its offset (at most 23:59), a flag `true` or `false`. A CSV record
  over 1 MiB (a line, or the lines of a quoted field) fails the import.
- Keys in a CSV report are percent-decoded once (a literal `+` stays `+`); a malformed escape, a key that is
  not UTF-8, an empty key or one over 1,024 bytes fails the import, as does an entry of another bucket. A key
  listed twice (or a version twice) fails it too: the import never chooses between two entries.
- ETags lose their quotes; an empty one is null. A delete marker has
  [no size, ETag, storage class or checksum](../format/schemas.md#amazon-s3). Times are microseconds, UTC.
  The owner and checksum-type columns are null: a report has no such fields.
- The manifest records the bucket as the source (the whole bucket, or `--prefix`), and the report it came
  from under `origin`. Its `source_time` is the report's creation time (`creationTimestamp`), left out when
  the report has none; a value that is no time in milliseconds fails the import. Its coverage's `consistency` is
  `eventual`: S3 does not promise that a report holds every recent write or delete.
- An empty bucket's report (a manifest that lists no files) gives an empty dataset.

## Ordering

S3 promises no order for a report's files, but each is usually sorted, and
[`swath import` puts the rest in order](swath-import.md#ordering). An ORC report is read through `duckdb` in every
`--mode`, with its `orc` extension (`INSTALL orc FROM community`), and
[takes disk](swath-import.md#disk-space) for a copy.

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

  A key prefix (logs/): the dataset holds the report's keys that start with it, and the manifest records it as the scope. Every entry is checked, also one outside it.

- <a id="option-work-dir"></a>[`--work-dir DIR`](#option-work-dir)\
  the local directory for a run's working files, never the dataset

  A listing's lock, journal and spill, or an import's copies of files and spill. A dataset directory holds its own, where swath resume looks for them, so swath list takes this with a bucket -o (GCS, S3 or Azure Blob) alone, and needs it there: swath resume DIR continues the run. swath import, which is not resumed, takes it with any -o, makes a directory of its own there and removes it at the end; its default is the output's workspace, or for a bucket -o the system's temporary directory (TMPDIR). Size it for the spill budget and a reserve.

### S3 Inventory

- <a id="option-all-versions"></a>[`--all-versions`](#option-all-versions)\
  every version and delete marker (s3-versions/v1), not the current objects

  Needs a report of all versions (its VersionId, IsLatest and IsDeleteMarker fields). Without it, a key's latest version that is not a delete marker is its row.

- <a id="option-anonymous"></a>[`--anonymous`](#option-anonymous)\
  send no credentials (a public bucket or container)

  Ignores any configured. For S3 it takes the region and the endpoint_url of the profile from the shared config file (\~/.aws/config) and reads nothing else of the AWS files, so a missing profile or a broken file fails nothing. Without it a source with no usable credentials fails (auth) before anything is read.

- <a id="option-ca-bundle"></a>[`--ca-bundle FILE`](#option-ca-bundle)\
  trust the certificates in this PEM file besides the system's

  For a service behind a private certificate authority. S3: default AWS_CA_BUNDLE.

- <a id="option-endpoint-url"></a>[`--endpoint-url URL`](#option-endpoint-url)\
  the service URL in place of the provider's own (emulators, MinIO)

  S3: path-style addressing unless --no-s3-path-style; default AWS_ENDPOINT_URL_S3, else AWS_ENDPOINT_URL, else the profile's endpoint_url. GCS: the JSON API base URL (fake-gcs-server). Azure Blob: the blob service URL, the account then its first path segment (Azurite). User information, a query and a fragment are refused.

- <a id="option-no-s3-dualstack"></a>[`--no-s3-dualstack`](#option-no-s3-dualstack)\
  do not use dual stack, also with AWS_USE_DUALSTACK_ENDPOINT

- <a id="option-no-s3-fips"></a>[`--no-s3-fips`](#option-no-s3-fips)\
  do not use FIPS, also with AWS_USE_FIPS_ENDPOINT

- <a id="option-no-s3-path-style"></a>[`--no-s3-path-style`](#option-no-s3-path-style)\
  address the bucket in the host name, also with --endpoint-url

- <a id="option-no-verify-ssl"></a>[`--no-verify-ssl`](#option-no-verify-ssl)\
  do not verify the service's TLS certificate (warns)

  For a test endpoint only.

- <a id="option-s3-credentials-file"></a>[`--s3-credentials-file FILE`](#option-s3-credentials-file)\
  read this shared credentials file in place of \~/.aws/credentials

  Default: AWS_SHARED_CREDENTIALS_FILE, else \~/.aws/credentials. A file that cannot be opened is refused. Credentials in the environment still come first, unless --s3-profile names a profile.

- <a id="option-s3-dualstack"></a>[`--s3-dualstack`](#option-s3-dualstack)\
  use the dual-stack (IPv6) endpoint

  Default: AWS_USE_DUALSTACK_ENDPOINT. Refused with --endpoint-url, where it would select nothing.

- <a id="option-s3-fips"></a>[`--s3-fips`](#option-s3-fips)\
  use the FIPS endpoint (s3-fips.REGION.amazonaws.com)

  Default: AWS_USE_FIPS_ENDPOINT. Refused with --endpoint-url, where it would select nothing.

- <a id="option-s3-path-style"></a>[`--s3-path-style`](#option-s3-path-style)\
  address the bucket in the path (default with --endpoint-url)

- <a id="option-s3-profile"></a>[`--s3-profile NAME`](#option-s3-profile)\
  the shared config profile: its credentials, region and endpoint

  Default: the AWS SDK chain (environment, AWS_PROFILE or default, SSO, web identity, IMDS).

- <a id="option-s3-region"></a>[`--s3-region NAME`](#option-s3-region)\
  the bucket's region

  Default: AWS_REGION, AWS_DEFAULT_REGION, the profile's, else us-east-1.

- <a id="option-s3-requester-pays"></a>[`--s3-requester-pays`](#option-s3-requester-pays)\
  accept the request charges of a requester-pays bucket

### Performance

- <a id="option-duckdb"></a>[`--duckdb COMMAND`](#option-duckdb)\
  the duckdb command line (1.5 or later) that sorts by range (default `duckdb`)

  It also reads ORC, with its orc extension.

- <a id="option-mode"></a>[`--mode auto|stream|range`](#option-mode)\
  how rows are put in order: auto streams, and sorts by range when it must (default `auto`)

  stream reads the files in parallel and repairs disorder (files that overlap are merged, files out of order sorted in memory); it fails where there is too much of either, which auto then sorts by range. range sorts with duckdb in key ranges. ORC is read through duckdb in every mode.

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
