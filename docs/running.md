# Save a bucket listing

<a id="run-large-listings"></a>

Save the metadata for a bucket or one prefix to a local directory. You can inspect the result and total or query its rows after the listing account has disconnected.

## Before you begin

<a id="listing-every-version"></a><a id="known-limits"></a>

Choose a source you have permission to list. The example uses two keys under `s3://bkt/logs/`. Substitute your bucket and prefix. For GCS use `gs://bucket/prefix/`, and for Azure Blob use `az://account/container/prefix/`. Find the address, credentials and permissions on [your source's page](sources/README.md). Check [known limits](guide/known-limits.md) if you need to [list historical versions](all-versions.md).

<a id="sizing-a-run"></a><a id="disk"></a><a id="memory"></a><a id="throttling"></a><a id="cost"></a>

Choose a new or empty output directory on a disk with room for the Parquet parts and temporary sorting files. When listing a mounted filesystem, put the output outside the directory you list. For a large first run, [size the disk](size-a-run.md#disk-sizing), [estimate request cost](measurements/listing-runs.md#cost) and [tune memory or requests](guide/tune-a-run.md) if the pilot hits a limit.

<a id="the-command"></a>

## 1. List the prefix with a deadline

Swath reads listing metadata throughout the prefix. LIST requests can incur charges for the bucket owner, or for you if you enable requester pays. The command writes `inventory` for anyone with access to that directory. A Swath dataset contains sorted Parquet parts and a committing manifest in SeekParquet format, with a registered schema and Swath metadata. [Dataset profile](dataset.md)

<!-- TestDocsBucketPages executes the bounded examples against local fixtures. -->
<!-- save-prefix:begin -->
```sh
swath list s3://bkt/logs/ -o inventory --max-duration 6h
```
<!-- save-prefix:end -->

<a id="stop-it-and-continue"></a><a id="stopping-and-resuming"></a>

Start with the provider's default worker count. The six-hour deadline bounds a service that keeps returning rows without ever finishing. The default has no deadline. At the deadline Swath exits 124. [Resume an interrupted listing](resume-and-refresh.md#resume-an-interrupted-run) to continue. A plain resume keeps the recorded duration for the new attempt.

<a id="while-it-runs"></a><a id="watching-a-run"></a>

On a terminal, watch the progress line on stderr. Parts can stay at zero while Swath lists keys ahead of the first part. In a log, request progress explicitly. [Watch a listing](watch-a-run.md#is-the-run-making-progress)

<a id="when-it-ends"></a>

## 2. Inspect the committed result

Read the verdict, source and coverage together. This projection reads the saved result on disk.

<!-- inspect-prefix:begin -->
```console
$ swath show inventory | awk 'NR == 1 || $1 == "source" || $1 == "coverage"'
inventory: complete
  source    s3://bkt/logs/
  coverage  nothing unreadable; no filters; no exclusions
```
<!-- inspect-prefix:end -->

A failure before listing, such as a missing bucket or access denied, can print only the cause (exit 1). If writing fails later, read the last error after the closing verdict. Restore write access and check whether the attempt can resume. [Failed publication](troubleshooting.md#a-part-could-not-be-published)

## Check it worked

Here the unfiltered listing reached the end of `logs/`. A key under a neighboring prefix belongs outside this result. A complete filtered listing covers only the recorded filters. A mounted filesystem listing can commit with unreadable entries and exit 3. Fix permissions and list again for complete coverage. [What a listing covers](results.md)

<a id="limits-and-the-outcome-of-record"></a>

<a id="list-it-again"></a><a id="overwrite-and-refresh"></a><a id="seeding-a-refresh-from-the-previous-dataset"></a>

Readers open `manifest.json` and the parts it names under `data/`. The run also keeps its workspace under `.swath/`, normally writes `run.json`, and can write `cuts.txt` to [seed a later listing](guide/repeat-a-listing.md). For a stop, consult this attempt's exit status and `error.json`. Add `--report FILE` at a fresh path outside the output directory to keep each attempt's report. [Exit status and outcome](reference/exit-codes.md#the-outcome-of-record)

<a id="more"></a>

<a id="reading-the-output"></a><a id="verify-a-dataset"></a>

## Next

[Query the rows](query.md), [verify a copy](guide/verify-a-copy.md#verify-a-dataset) or [schedule another listing](production.md).
