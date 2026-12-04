# Resume an interrupted listing

<a id="stop-resume-and-refresh"></a><a id="resume-an-interrupted-run"></a><a id="stopping-and-resuming"></a>

Continue a stopped object-store listing from the parts it has already saved. Keep the whole output directory, or the local work directory if the destination is a bucket.

## Before you begin

<a id="a-run-that-can-be-resumed"></a>

A sorted dataset listing of S3, GCS, flat-namespace Azure Blob or Vercel Blob can keep a journal under `.swath/`. An S3 folder walk, including the default on Cloudflare R2, and a Vercel walk resume by reading folders along the path to the last saved key. An older or diagnostic R2 range listing resumes with its range-listing warning. A filesystem walk, Azure hierarchical namespace, text output or live total has no journal. Run it again into a fresh destination or [replace the old listing](guide/repeat-a-listing.md#overwrite-and-refresh).

## 1. Identify the attempt

Stop a run with one Ctrl-C and let it release its directory. Only the first signal counts. Swath allows up to 20 seconds to exit. SIGINT, SIGTERM and SIGHUP ordinarily produce 130, 143 and 129 respectively. Closing an SSH session can send SIGHUP unless the process is protected by `nohup`. Quiet stderr still reports the interrupt as `swath: stopped by interrupt`.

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

Swath verifies every retained part's size and SHA-256 before listing. While the terminal says `verifying`, it can be reading many bytes without fetching a row. For 10,000 retained 64 MiB parts the published estimate is roughly 30 to 45 minutes. Its test read 1 GiB in sixteen 64 MiB files on a 16 GiB, 4-vCPU VM with a virtio disk. Three cold-cache MD5 runs reached 247, 306 and 376 MiB/s, and the warm run 511 MiB/s. Journal version 9 switched to SHA-256. End-to-end verification has not been remeasured with that digest. Without SHA extensions a CPU hashes SHA-256 slower than MD5. [Recovery measurement and assumptions](internals/measurements.md#recovery-and-part-count)

Swath lists after the last saved key. It can reuse complete, validated ranges from durable spill that fit the new spill cap. Other unpublished rows must be listed again. Retain the whole directory on the same disk or move that disk to another machine. Removing only `.swath/spill/durable/` before resume forces a relist after the saved parts. To observe the whole source again, start a fresh listing.

Saved rows keep their earlier observations. A key deleted since the stop can remain, and a key added in a retained range can be absent. On an unchanged source the ordered rows match an uninterrupted listing. [Durable spill](internals/ordering.md#durable-spill)

## Check it worked

<!-- resume-result:begin -->
```console
$ jq -c '{complete:.outcome.complete,rows:.output.rows_committed,retained:.output.rows_retained}' resume.json
{"complete":true,"rows":4,"retained":3}
```
<!-- resume-result:end -->

Here three rows survived the interruption. The final dataset holds all four. For a larger example, a NOAA run started on 2026-11-17 at 12:04:05 UTC with a rate cap of two requests per second, a one-second part interval and an 11-second deadline. It saved 2,033 rows in two parts before exit 124. Lifting the deadline produced 5,252 rows, including those 2,033, in four parts (128 KiB, 383 GiB of objects). [Recorded commands, prefix, saved key and closing lines](examples/testdata/evidence/large-runs/resume-prefix.txt)

<!-- example: resume-prefix -->
```text
  complete: 5,252 objects (2,033 from earlier attempts), 383 GiB in 4.0s · 795 keys/s → noaa (4 parts, 128 KiB)
  next: swath show noaa · swath du --from-dataset noaa
```

A subsequent resume on a completed local dataset exits 0.

<!-- complete-again:begin -->
```console
$ swath resume inventory
inventory is already complete: nothing to resume
```
<!-- complete-again:end -->

A committed partial dataset is final and returns 3 again. Fix the cause and start a new listing.

For an embedded command, `command.Resume` uses the same in-process queue, result, error types and progress callback as `command.List`. Set `Report` for this attempt, or use `"-"` for `Stdout`. [Go command package](../command/command.go)

## Next

- [Resolve a refused resume](troubleshooting.md#the-resume-is-refused) before attempting a replacement.
- <a id="a-dataset-in-a-bucket"></a>[Recover a dataset written to a bucket](guide/write-to-a-bucket.md#interrupted-then-resumed) using its work directory.
- <a id="overwrite-and-refresh"></a><a id="start-over-with---overwrite"></a><a id="refresh-from-the-previous-dataset"></a><a id="seeding-a-refresh-from-the-previous-dataset"></a><a id="warm-start-for-repeat-listings"></a>[Start over or seed a repeat listing](guide/repeat-a-listing.md).

## To move: docs/troubleshooting.md

### When a resume is refused

A resume refused for a changed option or setting (the first two rows) keeps the saved parts and the journal,
and the run can still be resumed with the original settings; a refused environment is recorded in `error.json`
(`"class": "refused"`).

| What Swath says | Why | What to do |
|---|---|---|
| exit 2, `--NAME is fixed for the run and cannot change on resume` | the option is not one a resume may change | give only the options `swath resume --help` lists, or start over with `--overwrite` |
| exit 2, `cannot resume: region was us-east-1, now eu-west-1 (start over with swath list --overwrite, or resume with the original settings)` | the environment or `--s3-profile` resolves another region or endpoint than the run's | restore the original environment, or start over with `--overwrite` |
| exit 2, `nothing to resume: no interrupted run in the output directory`, or `text output ... is not resumable` | no journal: a filesystem run, an Azure hierarchical namespace, a text output, or another directory | run `swath list` again with `--overwrite`, or into a new directory |
| exit 1, `journal version N is not supported`; exit 2, `an interrupted run written by swath 0.3`; exit 2, `this swath narrows the listing to the --include's literal prefix` (Azure Blob) | another Swath version started the run | finish it with that version, or start over with `--overwrite` |
| exit 1, `another swath process owns this output directory` | the stopped run has not exited yet, or a wrapper was killed and `swath` under it lives on | wait for that process to exit (stop a wrapper's whole process group), then resume |
| `"resumable": false` in `error.json` | the run cannot be continued as recorded: the bucket does not exist, it is in another region, or the service returned an invalid page (`cause` `protocol`) | fix the command, and start over with `--overwrite` |
| exit 3, `DIR is partial: ... it cannot be resumed` | a committed dataset that left out entries it could not read is final | fix the permissions and list again with `--overwrite`, or into a new directory |

The rarer refusals (a saved part or the journal changed on disk, a part that cannot be listed the same way
again) are in [The resume is refused](troubleshooting.md#the-resume-is-refused).
