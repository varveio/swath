# swath import s3-metadata

`swath import s3-metadata` converts a bucket's AWS S3 Metadata live inventory table into a Swath dataset of the
bucket, without listing the bucket. Experimental.

## Synopsis

<!-- synopsis:begin -->
```text
swath import s3-metadata SOURCE -o OUT [OPTIONS]
```
<!-- synopsis:end -->

## Description

S3 Metadata can keep a live inventory table of a bucket: an Apache Iceberg table, managed by AWS, with a row for
every object version and delete marker, updated as the bucket changes. `swath import s3-metadata` reads one
snapshot of that table and writes the dataset a listing of the bucket would: the current objects (schema
`swath/s3-objects/v1`), or with `--all-versions` every version and delete marker (`swath/s3-versions/v1`).
The output and the options every kind shares are described with [`swath import`](swath-import.md).

## How current the dataset is

The table follows the bucket with a delay, usually within an hour. The dataset is the bucket as the snapshot
has it: a change AWS had not yet written to the table is not in it. The manifest records the snapshot under
`origin`, and when AWS committed it as `source_time`, not as a listing time: the rows are the table's as of that
commit, and the bucket's as of some time before it. The dataset is recorded as `eventual`: a key that is missing
may have been written before the commit. The journal table, S3 Metadata's log of changes, is not read.

## Source

SOURCE is `s3://BUCKET`, the bucket the table is of, not the table's own address. A path after the bucket is a
usage error; `--prefix` keeps the keys under a prefix. S3 is asked for the bucket's metadata configuration, and
the import fails unless its live inventory table is `ENABLED` and `ACTIVE`: until then the table does not hold
the whole bucket.

SOURCE can also be a local copy of the table's directory, with its `metadata/` and `data/`. The file in
`metadata/` with the highest number is read. The table must name its bucket, be an inventory table and have its
backfill complete, as AWS records in its properties.

The table's current snapshot is resolved once and every read is of that snapshot. `--snapshot ID` reads an earlier
one: one the current snapshot was made from, on the table's `main` branch. AWS stages work on other branches, whose
snapshots may not hold the whole bucket; the import refuses them. AWS expires snapshots: one that is gone, or that
goes while it is read, fails the import, which never reads a later one in its place.

## Credentials and DuckDB

The `duckdb` command line (`--duckdb`) reads the table. A local copy needs DuckDB 1.5 or later with its
`iceberg` extension; `s3://BUCKET` needs 2.0 or later, and the `httpfs` and `aws` extensions too. Swath does not
install the extensions; the import fails naming the one that is missing:

<!-- import-extensions:begin -->
```sh
duckdb -c "INSTALL iceberg; INSTALL httpfs; INSTALL aws"
```
<!-- import-extensions:end -->

For `s3://BUCKET` the credentials are those of `--s3-profile` or the AWS SDK's chain, as `swath list` takes them. `duckdb` is
given them in its environment, never on its command line, afresh for each of its runs; one run cannot outlast
the credentials it began with. They need `s3:GetBucketMetadataTableConfiguration` on the bucket, and read access
to the table in S3 Tables.

## What the dataset holds

- For current objects, a key's row is its version with the greatest `sequence_number`; a key whose greatest is a
  delete marker has none. With `--all-versions` every row is kept, a key's most recent first, and the first is
  the latest (`is_latest`), also when it is a delete marker.
- A delete marker's size, ETag, storage class and checksum are null. An object written while the bucket had no
  versioning has the version ID `null`, as S3 lists it.
- The table's `is_multipart` (as `is_multipart_uploaded`), `encryption_status`, `is_bucket_key_enabled`,
  `kms_key_arn` and `sequence_number` are extra columns after the schema's; readers that check the schema ignore
  them. The owner and checksum-type columns are null: the table has no such fields.
- Object tags, user metadata and any column Swath does not know are dropped, and named in the report's
  `dropped_columns`.
- A row without a sequence number, two rows of a key with the same one or, with `--all-versions`, with the same
  version ID, a row of another bucket, an empty key or one over 1,024 bytes fails the import. So does a row the
  snapshot has without its fields, which AWS can write for a version that was gone before it was described: a
  later snapshot may not have it.
- The manifest records the bucket as the source (the whole bucket, or `--prefix`), and the table and snapshot
  under `origin`.
- A table without a snapshot gives an empty dataset, without `source_time`.

## Ordering

The table is in no order, so its rows are always [sorted by key range with `duckdb`](swath-import.md#ordering), and there
is no `--mode`.

## Options

<!-- flags:begin -->
### Output

- <a id="option-output"></a>[`-o, --output PATH`](#option-output)\
  the dataset: a local DIR, or a bucket prefix (s3://, gs://, az://)

- <a id="option-overwrite"></a>[`--overwrite`](#option-overwrite)\
  replace a previous dataset in a local -o

- <a id="option-prefix"></a>[`--prefix PREFIX`](#option-prefix)\
  only the keys under PREFIX (default: everything the source holds)

  A key prefix (logs/): the dataset holds the table's keys that start with it, and the manifest records it as the scope. The rows of other keys are not checked.

### S3 Metadata

- <a id="option-all-versions"></a>[`--all-versions`](#option-all-versions)\
  every version and delete marker (s3-versions/v1), not the current objects

  Without it, a key's most recent version is its row, and a key whose most recent version is a delete marker has none.

- <a id="option-s3-profile"></a>[`--s3-profile NAME`](#option-s3-profile)\
  the shared config profile: its credentials, region and endpoint

  Default: the AWS SDK chain (environment, AWS_PROFILE or default, SSO, web identity, IMDS).

- <a id="option-s3-region"></a>[`--s3-region NAME`](#option-s3-region)\
  the region of an s3:// SOURCE's bucket

  Default: AWS_REGION, AWS_DEFAULT_REGION, the profile's, else us-east-1.

- <a id="option-snapshot"></a>[`--snapshot ID`](#option-snapshot)\
  the table's snapshot to read (default: the current one)

  The current one or one it was made from: another is refused, as AWS stages unfinished work beside the table's main branch. AWS expires a table's snapshots, so an ID an earlier import recorded may be gone; the import then fails.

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

  It also reads the table, with its iceberg extension; s3://BUCKET needs 2.0 or later, with httpfs and aws too.

- <a id="option-part-size"></a>[`--part-size SIZE`](#option-part-size)\
  the encoded size a part is cut at (default `64MiB`)

- <a id="option-scratch"></a>[`--scratch DIR`](#option-scratch)\
  where temporary files go (default: in the output's workspace, or the system's for a bucket -o)

- <a id="option-seed-from"></a>[`--seed-from PATH`](#option-seed-from)\
  a previous dataset of the bucket, a local directory, whose key distribution sets the range sort's key ranges

  It is read from the dataset's cuts.txt, or from its key page index when that file is missing or refused. Without --seed-from, swath samples the input.

- <a id="option-workers"></a>[`-j, --workers N`](#option-workers)\
  goroutines reading files, sorting and encoding at once (default: one per CPU)

### Reporting

- <a id="option-report"></a>[`--report FILE`](#option-report)\
  write the import's JSON report to FILE (- for stdout)

<!-- flags:end -->

`swath import s3-metadata` also takes `-v`, `-q`, `--color` and `--log-format` ([swath(1)](swath.md#options)).

## Examples

A bucket's current objects, then a listing of the bucket that starts from the dataset's `cuts.txt`:

<!-- import-table:begin -->
```sh
swath import s3-metadata s3://logs -o logs-inventory
swath list s3://logs --seed-from logs-inventory -o logs-listing
```
<!-- import-table:end -->

Every version and delete marker, with a report:

<!-- import-versions:begin -->
```sh
swath import s3-metadata s3://logs -o logs-versions --all-versions --report import.json
```
<!-- import-versions:end -->

A local copy of the table's directory:

<!-- import-local:begin -->
```sh
swath import s3-metadata ./table -o logs-inventory
```
<!-- import-local:end -->

## See also

[`swath import`](swath-import.md#exit-status) (exit status),
[`swath import s3-inventory`](swath-import-s3-inventory.md), [`swath list`](swath-list.md),
[`swath show`](swath-show.md), [The Swath dataset format](../dataset.md)
