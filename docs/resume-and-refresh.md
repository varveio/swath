# Resume an interrupted listing

<a id="stop-resume-and-refresh"></a><a id="resume-an-interrupted-run"></a><a id="stopping-and-resuming"></a>

Continue a stopped object-store listing from the parts it has already saved. Keep the whole output directory, or the local work directory if the destination is a bucket.

## Before you begin

<a id="a-run-that-can-be-resumed"></a>

A sorted dataset listing of S3, GCS, flat-namespace Azure Blob, Vercel Blob or HDFS can keep a journal under `.swath/`. An S3 folder walk, including the default on Cloudflare R2, and the Vercel and HDFS walks resume by reading folders along the path to the last saved key. An older or diagnostic R2 range listing resumes with its range-listing warning. A filesystem walk, Azure hierarchical namespace, text output or live total has no journal. Run it again into a fresh destination or [replace the old listing](guide/repeat-a-listing.md#overwrite-and-refresh).

## 1. Identify the attempt

Stop a run with one Ctrl-C and let it release its directory. Only the first signal counts. Swath allows up to 20 seconds to exit. SIGINT, SIGTERM and SIGHUP ordinarily produce 130, 143 and 129 respectively. Closing an SSH session can send SIGHUP unless the process is protected by `nohup`. Quiet stderr still reports the interrupt as `swath: stopped by interrupt`.

If Ctrl-C arrives before the first part is durable, the closing lines can read:

<!-- interrupted-summary:begin -->
```text
  interrupted: 0 saved, 2,233,277 listed in 3.0s · 746,666 keys/s → inventory
  next: swath resume inventory
```
<!-- interrupted-summary:end -->

Use the local directory printed on the `next:` line. Swath quotes a path the shell would split or expand, using single quotes on Unix and double quotes on Windows, and prefixes a leading dash with `./`. Inspect the recorded command and saved position before resuming.

<!-- TestDocsBucketPages executes the bounded examples against local fixtures. -->
<!-- inspect-stop:begin -->
```console
$ swath show inventory | awk 'NR == 1 || $1 == "saved"'
inventory: interrupted run
  saved     3 parts, 3 rows; swath resume lists after "logs/c"
```
<!-- inspect-stop:end -->

For an orderly stop, check that `error.json` is from this attempt and says `resumable: true`. A deadline (124), stall (75), full disk (74) or a repaired failure (1) can leave a resumable dataset. A crash, SIGKILL or OOM kill can leave a journal without a fresh outcome. Nothing saved is lost; `swath resume DIR` continues it the same way. An old `error.json` does not tell you how this attempt ended. [Exit codes](reference/exit-codes.md)

<a id="resume-it"></a>

## 2. Restore access and continue

A fixed option is refused with exit 2 before it can change the saved run.

<!-- fixed-option:begin -->
```console
$ swath resume inventory --all-versions
stderr> swath: --all-versions is fixed for the run and cannot change on resume
stderr> See 'swath resume --help'.
```
<!-- fixed-option:end -->

The same rule applies to the layout of the saved parts.

<!-- fixed-part-size:begin -->
```console
$ swath resume inventory --part-size 1MiB
stderr> swath: --part-size is fixed for the run and cannot change on resume
stderr> See 'swath resume --help'.
```
<!-- fixed-part-size:end -->

Use the same source, route (including region and addressing), filters, schema, part size and destination. Restore access to the recorded credential files and CA bundle. Supply an Azure source SAS or S3 bearer-token command again if the original invocation needed it. Supply a destination Azure SAS explicitly on every resume. Secret values are omitted from the recorded command.

This command verifies the saved parts, makes further billable listing requests and writes the remaining parts in the same directory. It lifts the recorded deadline. Use a new finite duration for a supervised attempt and a fresh external path for its report.

<!-- continue-listing:begin -->
```sh
swath resume inventory --max-duration 0 --report resume.json --no-stats
```
<!-- continue-listing:end -->

The journal supplies the original command. Only the [options accepted by resume](commands/swath-resume.md#options) can override it. Last value wins. For example, `--no-anonymous` undoes `--anonymous` and `--adaptive-limit` undoes `--no-adaptive-limit`. A plain resume keeps the recorded time limit and spill cap. An external `--report` applies only to the attempt that requested it.

<a id="what-a-resume-keeps-and-lists-again"></a>

## 3. Account for retained work

Swath verifies every retained part's size and SHA-256 before listing. While the terminal says `verifying`, it can be reading many bytes without fetching a row. See the [verification timings and their limits](measurements/local-runs.md#retained-part-verification).

Swath lists after the last saved key. A folder walk rereads the folders on the path to it and skips those wholly before it, except on S3-compatible stores [those whose names admit another Unicode spelling](sources/s3-endpoints.md#cloudflare-r2). If the listing had already reached its end and saved its last part, resume commits the dataset without listing again.

Resume can reuse complete, validated ranges from durable spill that fit the new spill cap. Other unpublished rows must be listed again. Retain the whole directory on the same disk or move that disk to another machine. Removing only `.swath/spill/durable/` before resume forces a relist after the saved parts. To observe the whole source again, start a fresh listing.

Saved rows keep their earlier observations. A key deleted since the stop can remain, and a key added in a retained range can be absent. On an unchanged source the ordered rows match an uninterrupted listing. [Durable spill](internals/ordering.md#durable-spill)

## Check it worked

<!-- resume-result:begin -->
```console
$ jq -c '{complete:.outcome.complete,rows:.output.rows_committed,retained:.output.rows_retained}' resume.json
{"complete":true,"rows":4,"retained":3}
```
<!-- resume-result:end -->

Here three rows survived the interruption. The final dataset holds all four. See the [recorded NOAA deadline and resume](measurements/noaa-prefix.md).

A subsequent resume on a completed local dataset exits 0.

<!-- complete-again:begin -->
```console
$ swath resume inventory
inventory is already complete: nothing to resume
```
<!-- complete-again:end -->

A committed partial dataset is final and returns 3 again. Fix the cause and start a new listing.

## Next

- <a id="when-a-resume-is-refused"></a>[Resolve a refused resume](troubleshooting.md#the-resume-is-refused) before attempting a replacement.
- <a id="a-dataset-in-a-bucket"></a>[Recover a dataset written to a bucket](guide/write-to-a-bucket.md#interrupted-then-resumed) using its work directory.
- <a id="overwrite-and-refresh"></a><a id="start-over-with---overwrite"></a><a id="refresh-from-the-previous-dataset"></a><a id="seeding-a-refresh-from-the-previous-dataset"></a><a id="warm-start-for-repeat-listings"></a>[Start over or seed a repeat listing](guide/repeat-a-listing.md).
