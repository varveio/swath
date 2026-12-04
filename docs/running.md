# Save a bucket listing

<a id="run-large-listings"></a>

Save the metadata for a bucket or one prefix to a local directory. You can inspect the result and total or query its rows after the listing account has disconnected.

## Before you begin

Choose a source you have permission to list. The example uses two keys under `s3://bkt/logs/`. Substitute your bucket and prefix. For GCS use `gs://bucket/prefix/`, and for Azure Blob use `az://account/container/prefix/`. Find the address, credentials and permissions on [your source's page](sources/README.md).

Choose a new or empty output directory on a disk with room for the Parquet parts and temporary sorting files. When listing a mounted filesystem, put the output outside the directory you list. For a large first run, [estimate the space from a pilot](size-a-run.md).

<a id="the-command"></a>

## 1. List the prefix with a deadline

Swath reads listing metadata throughout the prefix. LIST requests can incur charges for the bucket owner, or for you if you enable requester pays. The command writes `inventory` for anyone with access to that directory. A Swath dataset contains sorted Parquet parts and a committing manifest in SeekParquet format, with a registered schema and Swath metadata. [Dataset profile](dataset.md)

<!-- TestDocsBucketPages executes the bounded examples against local fixtures. -->
<!-- save-prefix:begin -->
```sh
swath list s3://bkt/logs/ -o inventory --max-duration 6h
```
<!-- save-prefix:end -->

Start with the provider's default worker count. The six-hour deadline bounds a service that keeps returning rows without ever finishing. The default has no deadline. At the deadline Swath exits 124. A plain resume keeps the recorded duration for the new attempt.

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

A failure before listing, such as a missing bucket or access denied, can print only the cause (exit 1). If writing fails later, read the last error after the closing verdict. Restore write access and check whether the attempt can resume. [Failed publication](#failed-publication)

## Check it worked

Here the unfiltered listing reached the end of `logs/`. A key under a neighboring prefix belongs outside this result. A complete filtered listing covers only the recorded filters. A mounted filesystem listing can commit with unreadable entries and exit 3. Fix permissions and list again for complete coverage. [What a listing covers](results.md)

<a id="limits-and-the-outcome-of-record"></a>

Readers open `manifest.json` and the parts it names under `data/`. The run also keeps its workspace under `.swath/`, normally writes `run.json`, and can write `cuts.txt` for a later listing. For a stop, consult this attempt's exit status and `error.json`. Add `--report FILE` at a fresh path outside the output directory to keep each attempt's report. [Exit status and outcome](reference/exit-codes.md#the-outcome-of-record)

<a id="more"></a>

## Next

- <a id="stop-it-and-continue"></a><a id="stopping-and-resuming"></a>[Resume an interrupted listing](resume-and-refresh.md#resume-an-interrupted-run) after a signal or deadline.
- <a id="list-it-again"></a><a id="overwrite-and-refresh"></a><a id="seeding-a-refresh-from-the-previous-dataset"></a>[Replace or seed a listing](guide/repeat-a-listing.md) or [schedule it](production.md).
- <a id="sizing-a-run"></a><a id="disk"></a>[Size the disk](size-a-run.md#disk-sizing). <a id="memory"></a><a id="throttling"></a>[Tune memory and requests](guide/tune-a-run.md). <a id="cost"></a>[Estimate request cost](measurements/listing-runs.md#cost).
- <a id="listing-every-version"></a>[List historical versions](all-versions.md). <a id="reading-the-output"></a>[Query the rows](query.md). <a id="verify-a-dataset"></a>[Verify a dataset](query.md#verify-a-dataset). <a id="known-limits"></a>[Check known limits](guide/known-limits.md).

## To move: docs/troubleshooting.md

### Failed publication

A run that fails before listing starts, on a bucket that does not exist or access that is denied, prints one
`swath:` line with the cause (exit 1). A run that fails later prints a `failed:` closing line first, then the
`swath:` line; here the output directory's `data/` could not be written:

<!-- example: publish-failure -->
```text
  failed: 5,252 objects, 383 GiB in 6.0s · 869 keys/s
swath: encode: publish part 0: renameat .swath/parts/part-00000.parquet.claimed data/part-00000.parquet: permission denied
```

Restore write access to the dataset’s `data/` directory. Check this attempt’s `error.json` for `resumable: true` before resuming. [Recorded failure](examples/testdata/evidence/large-runs/publish-failure.txt)
