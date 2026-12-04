# Troubleshoot a running or stopped job

Match stderr or the report’s `outcome.cause` to a symptom below. Keep the local output or work directory
while you decide whether to resume. The request and spill messages below use fixed counts and times from
local fixtures. [Look up the exit code](../reference/exit-codes.md).

## The run was interrupted

SIGHUP (129), SIGINT (130), SIGTERM (143), a deadline (124), a stall (75) or a full disk or spill timeout
(74) can leave published parts and a journal. Inspect the stopped run with `swath show`. For a journaled
dataset, resume the local output or work directory.

A deadline prints one of these two lines, depending on whether the run can resume.

<!-- deadlines:begin -->
```text
swath: deadline: --max-duration reached (swath resume inv --max-duration 0 continues it without a deadline; a plain resume keeps the recorded one)
swath: deadline: --max-duration reached (it cannot be resumed: run it again with a longer --max-duration, or without one)
```
<!-- deadlines:end -->

Repeat a local or Azure hierarchical listing, a text export or a live total from the start. An interrupted
text export discards its temporary file and reports `no file written`. After recovery, check the selected
dataset’s coverage or the new file. [Resume an interrupted listing](../resume-and-refresh.md).

## The listing stopped with `protocol`, `omitted_keys` or `folder_limit`

Exit 1. Read the last line on stderr for the cause, or check the report or the dataset’s `error.json`.
An invalid page makes the journal unresumable. For `protocol`, choose a fresh destination or replace the
failed run with `--overwrite`. Resume after `omitted_keys` or a combined `folder_limit`. Confirm the
corrected run reaches the end of the intended scope.

| Cause or diagnostic | Remedy |
|---|---|
| `protocol`, S3-compatible page out of byte order or otherwise invalid | Identify R2 or B2 behind a custom host with `--s3-compat r2` or `--s3-compat b2`, or select `--s3-listing tree`. |
| R2 folder “could hold keys of the scope under another spelling” | R2 merges folder spellings. Choose a source ending in `/`. List the parent folder or each desired folder. |
| A second `is_latest` entry for one key with `--all-versions` | Start over. Select B2 compatibility on a custom B2 host. |
| `omitted_keys` | The store ended a listing early even on recheck. Resume once. If the omission repeats, the store needs correction. |
| `folder_limit`, `the folders being read at once would hold more than N MiB` | Resume with fewer `--workers`. |
| `folder_limit`, `folder "…" holds more than N MiB of entries` | A resume reaches the same limit. List subfolders separately if they cover the keys you need, or select `--s3-listing range` on an S3 store other than R2. |

[Check the S3-compatible store’s listing mode](../sources/s3-endpoints.md#s3-compatible-stores) or
[Vercel’s folder limits](../sources/vercel.md#limits-and-known-differences).

## A dataset in a bucket fails

For a bucket destination, resume the **local work directory**. It holds the lock, journal (when supported)
and spill. Check the source and destination addresses separately.

| Exit 2 diagnostic | Correct the next invocation |
|---|---|
| `a dataset in a bucket needs --work-dir DIR` | Give each GCS, S3 or Azure destination its own local work directory. |
| `the destination already holds a dataset (manifest.json)` | Swath cannot replace a remote dataset. Choose a fresh prefix. |
| `the destination overlaps the listed source` | Choose a different bucket or a prefix outside the listed source. |
| `is the output's own commit.json` | Move `--report` outside the work directory’s commit marker path. |

## The destination rejects my credentials

Match the option to the **destination** scheme. Fix the credential or grant before listing again.
[Check the destination permissions](write-to-a-bucket.md#what-it-needs).

| Message | Exit and remedy |
|---|---|
| `a credentials file (--output-gcs-credentials-file) is for a GCS destination` | 2. Remove this option unless writing to GCS. |
| `a profile and a region (--output-s3-profile, --output-s3-region) are for an S3 destination` | 2. Use these options only for S3. |
| `a shared access signature (--output-azure-sas-token) is for an Azure destination` | 2. Use a destination SAS only for Azure. |
| `was started with --output-azure-sas-token, which is never recorded` | 2. Give that option again on resume. A rotated SAS is fine. |
| Azure 403 `AuthorizationPermissionMismatch` or `AuthorizationFailure` | 1. Grant the missing SAS permission or Entra ID data role, then resume. |
| `authorized requests are not permitted for non-TLS protected (https) endpoints` | 1. If using Entra ID on an HTTP emulator endpoint, give the emulator a SAS. |
| `destination: remote: destination configuration:` | 1. Check the S3 destination profile, shared AWS configuration and CA bundle. |

## The bucket manifest may already exist

For exit 75, class `unresolved`, the manifest create was ambiguous. A readback can fail or find nothing
while a create is still pending. Swath retains every part. Resume the work directory to check or create
the same manifest. Without a journal (for example, a local source), settle whether the manifest exists
before deleting anything under the prefix.

| Exit 1 cause | Recovery |
|---|---|
| `lost_race` | Another run committed first. This run cleans up its own parts. Check `output.remote.orphans_left`. Resuming a journaled work directory retries cleanup. Write the new listing to another prefix. |
| `remote_altered` | A journaled part was replaced, deleted or changed. Start at a fresh prefix. |
| `candidate_mismatch` | The saved candidate and recovered parts disagree, for example if the journal lost its final record. The earlier manifest may still appear. Once no request can remain pending, read the prefix’s manifest. If absent, start at a fresh prefix. |
| `unsafe_layout` | A link or unexpected entry in `.swath/remote/` makes reuse unsafe. Inspect it and use a fresh work directory. |

## The commit succeeded but cleanup did not

The warning `the dataset is committed; its aftermath (orphan cleanup, run report) is not finished` means
orphan deletion or writing `run.json` failed. For a journaled run, resume the work directory. Successful
cleanup returns 0 for complete coverage or 3 for partial coverage. If cleanup fails again, inspect the new
error. Without a journal, inspect the committed manifest and `output.remote.orphans_left`. Preserve all
listed parts.

For S3, `output.remote.aborts_unconfirmed` above zero means an abort failed or could not be confirmed.
Incomplete multipart uploads can remain invisible in listings and billable. Configure a bucket lifecycle
rule to remove them. [Check what is left behind](write-to-a-bucket.md#what-is-left-behind).

<a id="is-the-run-stuck"></a>

## The run stops as stuck (exit 75)

<!-- stall-warning:begin -->
```text
swath: warning: no progress for 30s (the run is stopped as stuck at 1m0s)
```
<!-- stall-warning:end -->

A zero rate or `retrying:` can precede the warning halfway through `--stall-timeout` (default 10 minutes). Verification,
rows, parts and advancing pages reset the clock, including the first 1,024 consecutive empty continuing
pages per chain. Failed, throttled and hung requests do not. [Read the progress file](../reference/progress.md).

<!-- stall-outcome:begin -->
```text
swath: stuck: no progress within the stall timeout (stuck_timeouts)
```
<!-- stall-outcome:end -->

| Report cause | What to check |
|---|---|
| `stuck_timeouts` | Requests timed out. Raise `--stall-timeout` for a service that routinely takes minutes to answer. |
| `stuck_throttle` | Requests were throttled. |
| `stuck_empty_chain` | Empty continuing pages exceeded the allowance. |
| `stuck_no_rows` | Other failures, hangs or a stopped pipeline. |

Stderr names the dump of every goroutine in `DIR/.swath/stacks-stuck.txt`. Resume once. If the same output
stalls again, [keep the stack dump and report](report-a-problem.md). An Azure namespace check repeatedly
returning 503 `ServerBusy` can stall before listing. Rerun once it answers.

On 2026-11-17 a local test server stopped answering after 1.5 seconds. With `--stall-timeout 1m` and
`--progress --progress-interval 15s`, a part at 30 seconds restarted the clock. Of 743,000 objects listed,
503,000 were saved in one 2.10 MiB part when the run stopped at 1m36s.
[Read the recorded run and all samples](https://github.com/varveio/swath/blob/8d5fa653e2486aea4f51a204aabb66f22b78e785/docs/watch-a-run.md#is-the-run-stuck).

<details>
<summary>Recorded stall on a local test server</summary>

<!-- example: stall -->
```text
  listing · 743,000 objects · 3.04 TiB · 2.0s elapsed · 371,500 keys/s (avg 371,500) · 0 parts · 64 in flight · 887 API calls
  listing · 743,000 objects · 3.04 TiB · 18.0s elapsed · 0 keys/s (avg 41,278) · 0 parts · 64 in flight · 887 API calls
  listing · 743,000 objects · 3.04 TiB · 34.0s elapsed · retrying: context deadline exceeded · 1 part · 64 in flight · 951 API calls
  listing · 743,000 objects · 3.04 TiB · 50.0s elapsed · retrying: context deadline exceeded · 1 part · 64 in flight · 951 API calls
swath: warning: S3 127.0.0.1:19424: context deadline exceeded (retrying; 65 attempts; the run stops as stuck after 1m0s without progress)
swath: warning: no progress for 30s (the run is stopped as stuck at 1m0s)
  listing · 743,000 objects · 3.04 TiB · 1m06s elapsed · retrying: context deadline exceeded · 1 part · 64 in flight · 1,015 API calls
  listing · 743,000 objects · 3.04 TiB · 1m22s elapsed · retrying: context deadline exceeded · 1 part · 64 in flight · 1,015 API calls
swath: warning: no progress for 1m2s (stuck_timeouts): stopping the run as stuck
swath: warning: goroutine dump written to stall/.swath/stacks-stuck.txt
  stopped: no progress within --stall-timeout; 503,000 saved, 743,000 listed in 1m36s · 7,738 keys/s → stall (1 part, 2.10 MiB)
  next: swath resume stall
swath: stuck: no progress within the stall timeout (stuck_timeouts); every request was failing: S3 127.0.0.1:19424: context deadline exceeded (192 attempts)
```

[Recorded stall transcript](../examples/testdata/evidence/large-runs/stall.txt)

</details>

## Parts stop increasing while rows still arrive

One slow range at the front of the key space can hold back every later part while listing continues.
`part_age_ms` grows and Swath spills the rows listed ahead. It writes the parts once that range answers.
Watch free disk space and [size the disk](../size-a-run.md#disk-sizing).

## The run crawls under throttling

While the run continues, `throttles` rises and `limit` falls below `--workers`. On a shared quota set
`--request-rate` below your share. If sustained throttling drives the limit close to one, combine
`--no-adaptive-limit` with an explicit request rate. Check whether rows advance on successive samples.
[Watch throttling](tune-a-run.md#throttling).

## A warning repeats about failing requests

<!-- request-warning:begin -->
```text
swath: warning: S3 127.0.0.1:9: 503 Service Unavailable (retrying; 14 attempts; the run stops as stuck after 10m0s without progress)
```
<!-- request-warning:end -->

Outside quiet mode, a cause that persists for ten seconds without a successful answer produces a warning,
at most once a minute per cause. Check the endpoint, network and `--endpoint-url`. A warning can clear
while the run continues. If it reaches the stall timeout (75) or deadline (124), the final error can name
the failure even when the run was too short to warn.

<!-- deadline-failing:begin -->
```text
swath: deadline: --max-duration reached (it cannot be resumed: run it again with a longer --max-duration, or without one); every request was failing: S3 127.0.0.1:1: connection refused (30 attempts)
```
<!-- deadline-failing:end -->

## The endpoint cannot be reached

<!-- unreachable:begin -->
```text
swath: warning: S3 127.0.0.1:9000: connection refused (retrying; 25 attempts; nothing has answered: the run stops as unreachable 30s after the first attempt)
swath: list s3://bucket/: endpoint http://127.0.0.1:9000 cannot be reached (connection refused): nothing has answered in 30.4s; check the endpoint address, and that the service is running
```
<!-- unreachable:end -->

Exit 75, cause `unreachable`. No request has reached the service and connections were refused, the host
was missing or there was no route for 30 seconds (at most half a positive stall timeout). Check
`--endpoint-url`, `AWS_ENDPOINT_URL` or `STORAGE_EMULATOR_HOST`, and that your MinIO, Azurite or GCS
emulator is running.

If no part was published, Swath removes its journal and work files. Read the external report and rerun on
the same destination. A resume with published parts keeps its journal. Resume once the endpoint answers.
Later outages, timeouts and connection resets wait for the ordinary stall timeout. Check that answered
requests increase.

## The disk filled (exit 74)

For `no_space`, a part, journal, spill or manifest write exceeded the available space or quota. Free space
or move the local directory to a larger disk, then resume if journaled. Size a sorted unseeded run for
almost every row spilling once. A seed can reduce spill. An explicit `--spill-budget` makes listing wait
when the cap fills. [Size the disk](../size-a-run.md#disk-sizing).

## Listing has waited on the output

<!-- spill-pressure:begin -->
```text
swath: spill cap too small: listing has waited on the output for 2m0s: the spill cap cannot hold the rows listed ahead of it (spill 91.0 GiB, cap 91.0 GiB, free-space reserve 1.00 GiB); the output writes 9,800 rows/s; the cap follows the spill disk: grow the disk, or free space on it, and listing continues, or let it run: it finishes, slowly
```
<!-- spill-pressure:end -->

After two minutes of waiting, Swath reports spill pressure and repeats every 30 minutes while it lasts.
Check `order.spill_pressure_since` in progress and `diagnostics.resources.spill.refused` in the report.
With the default cap, growing the spill disk lets the next frame use the room. The report’s
`diagnostics.resources.spill.cap_raises` counts increases. Otherwise the run can finish slowly, sometimes
at only a few rows per second.

If you set a fixed cap, the warning gives the resume command.

<!-- fixed-cap:begin -->
```text
swath: spill cap too small: listing has waited on the output for 2m0s: the spill cap cannot hold the rows listed ahead of it (spill 91.0 GiB, cap 91.0 GiB, free-space reserve 1.00 GiB); the output writes 9,800 rows/s; stop the run and resume it with more disk or a larger --spill-budget (swath resume inventory --spill-budget SIZE), or let it run: it finishes, slowly
```
<!-- fixed-cap:end -->

A plain resume keeps an explicit cap. A default cap is recalculated from free space. With
`--spill-wait-timeout`, continuous pressure can stop the run with exit 74 and cause `spill_budget`.

<!-- spill-timeout:begin -->
```text
swath: spill cap too small: listing has waited on the output for 30m0s: the spill cap cannot hold the rows listed ahead of it (spill 91.0 GiB, cap 91.0 GiB, free-space reserve 1.00 GiB); the output writes 9,800 rows/s; stopped by --spill-wait-timeout 30m0s: resume it with more disk or a larger --spill-budget (swath resume inventory --spill-budget SIZE)
```
<!-- spill-timeout:end -->

## Memory is higher than `--sort-buffer`

Request pages, directories being read, encoders, the tail after listing and garbage collection add to
buffered rows. Swath sets no total process-memory limit. Compare `process.peak_rss_bytes` in the report on
a representative prefix. Lower workers and encoders along with the sort budget. Lowering only the budget
can increase spill without reducing the peak. [Size the memory budget](tune-a-run.md#memory).
