# swath import

`swath import` converts a store's own record of its keys, such as an AWS S3 Inventory report, or a listing another tool
made, into a Swath dataset, without listing the source. Experimental.

## Synopsis

<!-- synopsis:begin -->
```text
swath import KIND SOURCE -o OUT [OPTIONS]
```
<!-- synopsis:end -->

## Description

KIND names what SOURCE is: `swath import` never guesses it, and hands SOURCE to the kind, which checks it.
Each kind writes the dataset a listing would, with a `cuts.txt` that `swath list --seed-from` takes, unless it has no
row or the file cannot be written: `cuts_file` in the `--report` file says which. Each takes the [options](#options)
below and its own; a flag of another kind is an unknown flag. In every kind `--prefix` imports only the keys under it,
recorded as the dataset's scope.

## Origin and time

The manifest records the source as complete for its scope (`listing` can say otherwise), with no listing time. Under `origin` it says what
it was made from, its `kind` the KIND ([The dataset format](../dataset.md#the-swath-extension)). Every kind
but `hdfs-fsimage` writes `consistency` `eventual`, and `source_time` when its source, or `--listed-at`,
states a time. The `--report` file names the KIND in its `kind` member too. Varve 0.3.0 cannot read an imported dataset, because it has no
listing time ([#872](https://github.com/varveio/swath/issues/872)).

## Kinds

| KIND | SOURCE | Reference |
|---|---|---|
| `s3-inventory` | an AWS S3 Inventory report's `manifest.json` or its directory, local or `s3://BUCKET/PATH` | [`swath import s3-inventory`](swath-import-s3-inventory.md) |
| `s3-metadata` | the bucket an AWS S3 Metadata live inventory table is of (`s3://BUCKET`), or a local copy of the table's directory | [`swath import s3-metadata`](swath-import-s3-metadata.md) |
| `gcs-insights` | the linked BigQuery dataset of a GCS Storage Insights dataset, `bq://PROJECT.DATASET`, with `--bucket` | [`swath import gcs-insights`](swath-import-gcs-insights.md) |
| `gcs-inventory` | the `_manifest.json` of a GCS inventory report in Parquet, local or `gs://BUCKET/PATH` | [`swath import gcs-inventory`](swath-import-gcs-inventory.md) |
| `hdfs-fsimage` | an HDFS NameNode image (fsimage) on local disk, with `--hdfs-nameservice` | [`swath import hdfs-fsimage`](swath-import-hdfs-fsimage.md) |
| `listing` | a local Parquet file, or a directory of them, with a row per entry of a source Swath does not list | [`swath import listing`](swath-import-listing.md) |

## Destinations

The output is a local directory, owned as `swath list -o` owns it, or a bucket prefix with no manifest. An import writes
no text and nothing to stdout: a name that means either to `swath list` (`-`, `out.tsv`) or that it refuses (`x.parquet`)
is a usage error. End a directory's name in `/` to keep such an ending. Only
`--overwrite` replaces a local dataset (readable until the new one commits) or an interrupted import's remains. The
dataset it replaces must have the same schema: write to a new directory to go from current objects to `--all-versions`.
A local report that `duckdb` is to read cannot have `*`, `?` or `[` in its path, which `duckdb` reads as a pattern.

## Ordering

A dataset is in key order, and what a store writes usually is too. So an import reads the files as they are, several
at once and each into parts of its own, and checks the order of every row. Files whose key ranges overlap are merged,
and files out of order are read again and sorted in memory. The rows are sorted with the `duckdb` command line only
when that is not enough:

- more than 102 files form one connected group, in which key ranges overlap or touch from one file to the next; or
- a file is out of order, and it and the files merged with it hold more than 5 million rows to import, or 4 GiB of
  them in memory.

`duckdb` sorts the rows a key range at a time. Anything else wrong with the source fails the import, sizes that sum to
2^63 bytes or more included; when some sizes are unknown, the known ones may be refused too.

| KIND | Arrives in key order | Needs `duckdb` |
|---|---|---|
| `s3-inventory` | usually, though S3 does not promise it | past the limits above; always for an ORC report |
| `s3-metadata` | no | always |
| `gcs-insights` | yes, sorted by BigQuery | only with `--staging`, past the limits above |
| `gcs-inventory` | each file does, and the files overlap | past the limits above |
| `hdfs-fsimage` | no: its whole index is sorted [in memory](swath-import-hdfs-fsimage.md#memory) | never |
| `listing` | it need not | past the limits above |

Each kind takes those of these flags it has a use for:

- `--mode` is `auto` unless you set it, and does the above. `stream` never sorts with `duckdb`: past the limits it fails.
  `range` sorts with `duckdb` at once.
- `--seed-from` names a previous dataset of the bucket, a local directory, whose key distribution sets the key ranges to
  sort by. It is read from the dataset's `cuts.txt`, or from its key page index when that file is missing or refused.
  Without `--seed-from`, Swath samples the input. An import that does not sort by range has no use for it, and
  `--mode stream` refuses it.
- `--duckdb` names the command, version 1.5 or later. Releases after 0.6.0 have an
  [image for imports](../guide/run-the-container.md#1-choose-the-image) with DuckDB and every extension the kinds need;
  the `swath` image has neither. DuckDB's extensions are loaded from your home directory, where `INSTALL` puts them, or
  from the directory the environment variable `SWATH_DUCKDB_EXTENSION_DIR` names, laid out alike
  (`v2.0.0/linux_amd64/`).

A `--seed-from` or `--duckdb` that cannot be used is refused before any row is read, needed or not.

For a kind that has both ways, the `--report` file says which was taken (`mode_used`, `stream` or `range`) and, when
`auto` had to sort, why (`fallback_reason`).

## Disk space

No kind needs a bucket for temporary files, though `gcs-insights` can
[take one](swath-import-gcs-insights.md#large-buckets) for a large bucket. `--work-dir` holds a copy of each file of a
report in a bucket while it is read: about as many as `--workers`, and all of those merged together. When `duckdb`
[sorts the rows](#ordering), `--work-dir` holds the whole of such a report, the rows on their way to the parts and what
`duckdb` spills. An S3 Inventory report in ORC, local or not, also takes a Parquet copy of each file while it is read.
An S3 Metadata table is read where it is: only its rows are copied.

The parts of an output in a bucket are uploaded as they are encoded, and take no disk. Some are uploaded again when files
turn out to overlap; the first ones are deleted. In the `--report` file, `orphans_left` counts any that could not be, and
`orphans_unproven` uploads that were started but not seen to finish, which are left alone.
Both are -1 when the import could not read its record of the uploads: it deleted none, and cannot say how many are left.

## Options

Every kind takes these; each kind's page lists them with its own.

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

- <a id="option-work-dir"></a>[`--work-dir DIR`](#option-work-dir)\
  the local directory for a run's working files, never the dataset

  A listing's lock, journal and spill, or an import's copies of files and spill. A dataset directory holds its own, where swath resume looks for them, so swath list takes this with a bucket -o (GCS, S3 or Azure Blob) alone, and needs it there: swath resume DIR continues the run. swath import, which is not resumed, takes it with any -o, makes a directory of its own there and removes it at the end; its default is the output's workspace, or for a bucket -o the system's temporary directory (TMPDIR). Size it for the spill budget and a reserve.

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

`swath import` also takes `-v`, `-q`, `--color` and `--log-format` ([swath(1)](swath.md#options)).

## What it reports

An import ends with a listing's result line (`complete: ...`), then a line that says what the dataset was made from, with
its date when the source has one, and why `duckdb` sorted the rows if it had to.

The `--report` file has a [run report](../reference/run-report.md)'s `report_version`, `build`, `attempt` and `outcome`,
with the same meaning, then `kind` and the kind's own members, which can change while imports are experimental.

## Examples

An S3 Inventory report on local disk, a bucket's S3 Metadata inventory table, a bucket in a GCS Storage Insights
dataset, a GCS inventory report in a bucket, an HDFS NameNode image, and a listing another tool made:

<!-- import-kinds:begin -->
```sh
swath import s3-inventory ./inventory/manifest.json -o bucket-inventory
swath import s3-metadata s3://logs -o logs-inventory
swath import gcs-insights bq://my-project.my_insights --bucket logs -o logs-inventory
swath import gcs-inventory gs://logs-reports/daily/report_manifest.json -o logs-inventory
swath import hdfs-fsimage ./fsimage_0000000000000004242 --hdfs-nameservice analytics -o analytics-namespace
swath import listing mirror.parquet --source-uri https://example.org/pub/ -o mirror-inventory
```
<!-- import-kinds:end -->

## Exit status

The [exit codes](../reference/exit-codes.md) are a listing's. 3 is a dataset that is committed and lacks entries: that of
a `listing` marked `--partial`. 2 is a
usage error, which writes no report, or an output that may not be written, which does. The usage errors are a missing or
unknown KIND, a malformed command line, and one the kind refuses: its own flags missing, conflicting or malformed, or a
SOURCE of a form it does not read.

An import that fails before it commits leaves no dataset at the destination: what it copied, spooled or
encoded is removed, and a dataset it was to replace is left as it was. The corrected command runs on the same
`-o`, unless something else was put there, such as the `--report` file: keep that outside. The `--report` file is written last, after the commit, and also when the import
fails (a usage error aside). So a failed import can still write its report, and a report that cannot be
written exits 1 though the dataset is committed.

Exit 75 with class `unresolved` is a bucket's manifest that may or may not have been written, and may still appear.
Every part uploaded is kept, and none may be deleted while there is no manifest: not finding one proves nothing. If
`manifest.json` is under the destination, the dataset is complete. If not, import again to the same destination. A
manifest is created only where there is none, so exactly one of the two stands, whichever comes first; if it is the
earlier one, the new import fails and deletes its own parts. Once a manifest is there and no import to the destination
runs, the parts under `data/` that it does not name can be deleted.

An import killed before it can clean up leaves the parts it uploaded under `data/`, in a directory no other import uses. In a
local directory its remains are an interrupted import, which only `--overwrite` replaces. `swath show` names it, unless it
was to replace a dataset: that one is still there, and is what `swath show` prints.

An import cannot be resumed (`swath resume` continues listings only): run it again, and it starts over.

## See also

[`swath import s3-inventory`](swath-import-s3-inventory.md),
[`swath import s3-metadata`](swath-import-s3-metadata.md),
[`swath import gcs-insights`](swath-import-gcs-insights.md),
[`swath import gcs-inventory`](swath-import-gcs-inventory.md),
[`swath import hdfs-fsimage`](swath-import-hdfs-fsimage.md),
[`swath import listing`](swath-import-listing.md),
[`swath list`](swath-list.md), [`swath show`](swath-show.md), [The Swath dataset format](../dataset.md)
