# swath import hdfs-fsimage

`swath import hdfs-fsimage` converts an HDFS NameNode image (an fsimage file) into a Swath dataset of the namespace,
without contacting the cluster. Experimental: its flags and output may change.

## Synopsis

<!-- synopsis:begin -->
```text
swath import hdfs-fsimage IMAGE -o OUT [OPTIONS]
```
<!-- synopsis:end -->

## Description

A NameNode saves its namespace now and then as an image: every file, directory and symlink, with sizes, times, owners
and permissions. `swath import hdfs-fsimage` reads one and writes a row for each entry below the root
([schema](../format/schemas.md#hdfs-entries) `swath/hdfs-entries/v1`). The output and the options every kind shares are
described with [`swath import`](swath-import.md).

## Image

IMAGE is a regular file on local disk, in the protobuf format of Hadoop 2.7 through 3.4 (layout versions -63 to -67). Get one with
`hdfs dfsadmin -fetchImage DIR`, or copy one from the directory `current` of the NameNode's metadata, never one that
is still being written. A compressed image must use the `DefaultCodec` or `GzipCodec`; another is refused.

An image does not name its cluster. `--hdfs-nameservice` does, and the dataset's source is `hdfs://NAME`. With
`--hdfs-version-file`, the import also checks that the image is of that file's namespace.

## How current the dataset is

The image holds the namespace as of its last transaction, and not the time of it. So the dataset has no
`source_time`: the manifest records `transaction_id` under `origin`, with the image's name, size, SHA-256 and namespace ID.
Of two images of one namespace, the one with the higher transaction ID is the later.

## Memory

An image is in no key order, so the import holds an index of the whole namespace, which must fit in memory, with
`--prefix` too. Allow some 350 bytes for each inode, more where names are long. A synthetic image of 12 million entries
with names of 20 bytes took 3.6 GiB at its peak. The import does not use `duckdb`; for disk, see
[Disk space](swath-import.md#disk-space).

## What the dataset holds

- Files that are open for writing have the length the image records, which can lack recent writes.
- An entry that only a snapshot keeps is left out. The `--report` file counts it in `unreachable`.
- Names are kept byte for byte, UTF-8 or not. `--prefix` itself must be UTF-8.
- Quotas, ACLs, extended attributes, storage policies and block locations are left out.
- A malformed image fails the import. So do a name, owner, group or symlink target over 24,000 bytes, more than the longest path HDFS
  takes, a key over 65,536 bytes, and file lengths that sum to 2^63 bytes or more.

`swath show` and `swath du --from-dataset` read the dataset, and so do SQL and the [reader package](../../reader/README.md).
To list a live namespace instead, see [HDFS](../sources/hdfs.md).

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

  The key of a directory in the image (warehouse/logs/): the dataset holds what is under it, keyed from the root, and the manifest records it as the scope.

- <a id="option-work-dir"></a>[`--work-dir DIR`](#option-work-dir)\
  the local directory for a run's working files, never the dataset

  A listing's lock, journal and spill, or an import's copies of files and spill. A dataset directory holds its own, where swath resume looks for them, so swath list takes this with a bucket -o (GCS, S3 or Azure Blob) alone, and needs it there: swath resume DIR continues the run. swath import, which is not resumed, takes it with any -o, makes a directory of its own there and removes it at the end; its default is the output's workspace, or for a bucket -o the system's temporary directory (TMPDIR). Size it for the spill budget and a reserve.

### HDFS image

- <a id="option-hdfs-nameservice"></a>[`--hdfs-nameservice NAME`](#option-hdfs-nameservice)\
  the namespace's name, for the dataset's source, hdfs://NAME (required)

  A label: an image does not record it, and Swath does not resolve or contact it. Letters, digits, '.', '-', '\_' and ':'.

- <a id="option-hdfs-version-file"></a>[`--hdfs-version-file FILE`](#option-hdfs-version-file)\
  the VERSION file beside the image, whose cluster and block pool IDs the manifest records

  The import is refused when the file is of another namespace than the image.

### Performance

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

`swath import hdfs-fsimage` also takes `-v`, `-q`, `--color` and `--log-format` ([swath(1)](swath.md#options)).

## Examples

The newest image of a cluster, fetched under the name its NameNode gives it:

<!-- import-image:begin -->
```sh
hdfs dfsadmin -fetchImage .
swath import hdfs-fsimage ./fsimage_0000000000000004242 --hdfs-nameservice analytics -o analytics-namespace
```
<!-- import-image:end -->

One directory, from a copy of the NameNode's `current` directory:

<!-- import-directory:begin -->
```sh
swath import hdfs-fsimage ./current/fsimage_0000000000000004242 --hdfs-nameservice analytics --hdfs-version-file ./current/VERSION --prefix warehouse/logs/ -o logs-namespace
```
<!-- import-directory:end -->

## See also

[`swath import`](swath-import.md#exit-status) (exit status), [`swath show`](swath-show.md),
[The Swath dataset format](../dataset.md), [HDFS entries](../format/schemas.md#hdfs-entries)
