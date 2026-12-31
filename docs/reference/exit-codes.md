# Exit codes

Use the process status to decide whether to accept the output, resume the run or correct the command. For
a listing, report version 1 records the same decision in `outcome.exit_code`, `outcome.class`,
`outcome.cause` (when known) and `outcome.resumable`. A successful `swath show` exits 0 even when the
dataset it describes is partial or the job it describes stopped.

<a id="exit-status"></a>
<a id="limits-and-the-outcome-of-record"></a>

## What a supervisor does with each code

| Exit | Class | Meaning and action |
|---|---|---|
| 0 | `ok` | Command completed. A dataset committed, text rows or totals were written, or a resume found a complete dataset. If a downstream reader closed stdout early, the command also succeeds. Check `complete` (false) and `stop_reason` (`downstream_closed`) before using the stream. |
| 1 | `fatal` | Correct the failure. Resume a journaled run only when the outcome says it is resumable. See the causes below. |
| 2 | `usage`, `refused` | Correct the arguments or restore the run’s recorded identity. Keep the parts and journal. A parser error can occur before a report path is read. |
| 3 | `incomplete` | Rows, totals or a committed dataset are usable within their recorded coverage. Accept the partial result or fix the cause and list again. Resuming a committed partial dataset returns 3. |
| 74 | `disk_full` | `no_space` means a part, spill, journal or manifest write met ENOSPC or EDQUOT. Free space or move the directory to a larger disk. For `spill_budget`, increase spill space or the fixed cap before resuming. |
| 75 | `stuck` | Inspect the cause below. Resume once if resumable. A second stall on the same output needs investigation. For `unreachable` with no retained work, correct the endpoint and rerun the original command. |
| 75 | `unresolved` | `commit_unresolved`: the bucket manifest may still appear. All parts are retained. Resume the work directory to resolve or retry the same commit. Without a journal, check the prefix for its manifest before deleting anything. |
| 124 | `deadline` | The output was unfinished at `--max-duration`. Resume within a separate budget of attempts or total time. A source can keep producing rows and exceed every attempt’s deadline. |
| 129 | `terminated` | SIGHUP, often a closed terminal or SSH session. Resume saved work. A process that inherited an ignored SIGHUP, as with `nohup`, continues. |
| 130 | `interrupted` | SIGINT. Resume saved work. |
| 143 | `terminated` | SIGTERM. Resume saved work. |

S3 (including compatible stores and folder walks), GCS, flat Azure Blob, Vercel Blob and HDFS can resume dataset
runs with an intact journal. Give `swath resume` the local output directory or the bucket destination’s
local work directory. Repeat filesystem listings, Azure hierarchical listings, text exports and live
totals from the beginning. A plain resume keeps a recorded spill budget. The default cap follows available
disk space, including disk added while the run is waiting.
[Recover a running or stopped job](../guide/troubleshoot-a-run.md).

For exit 3, `outcome.complete` is false. Check the report’s `outcome.unreadable` and the manifest’s
`coverage.unreadable`. A finalized diagnostic sample with `stop_reason` set to `max_keys` also returns 3
when read by `swath du --from-dataset` or `swath resume`. A committed partial dataset has no `error.json`.
The ordinary closing line explains the partial verdict. With `-q` the error line gives the reason.

## Causes of a fatal exit

| Cause or symptom | How to proceed |
|---|---|
| `auth`, `access_denied`, disk error or read-only filesystem | Restore credentials, list permission or a writable disk. A journaled run can then resume. |
| `not_found`, `region_redirect` | Correct the missing bucket or container, endpoint or S3 region and start a new run. After `region_redirect` with nothing saved, the corrected command takes the same `-o`. |
| Another process owns the output | Let the owner finish. This attempt cannot take over its lock. |
| `protocol` | The journal cannot resume after an invalid service page, two latest versions of one key, or an R2 folder that could contain keys of the scope under another spelling. Correct the source or mode and start over. |
| `parse` | The store, or a proxy before it, kept answering one listing request with success and a body that is no listing: five times over, the client's retries each time. The message says what was wrong with it. Check the endpoint, then resume a journaled run. |
| `omitted_keys` | The store ended a page chain early and a recheck still missed known keys. Resume to recheck the range. |
| `folder_limit` | Resume with fewer workers for a combined active-folder limit. One oversized folder requires a different scope or listing mode. |
| `part_limit`, `manifest_limit` | More than 100,000 parts, or a manifest too large for readers (possible with long local keys). Start over with a larger `--part-size`, a larger or zero `--part-max-rows`, or a longer `--part-interval`. |
| `object_bytes_limit` | The sizes of the dataset's objects sum to 2^63 bytes or more, past what a dataset records. Look for a wrong size in the source (sparse local files count at their full length), or narrow the scope, and start over. |
| `prefix_limit`, `inode_limit` | The total exceeds `--max-prefixes`, or tracks more multiply linked files than `swath du --max-inodes` permits. Adjust the applicable limit and rerun. |
| `unsafe_layout`, `lost_race`, `remote_altered`, `candidate_mismatch` | Inspect the local layout, competing manifest, changed part or ambiguous saved manifest before taking action. [Match the bucket failure](../guide/troubleshoot-a-run.md#a-dataset-in-a-bucket-fails). |

A provider can also report `throttle`, `timeout` or `unsupported`. Read the class with the cause.
A destination upload that exhausts retries gives a fatal outcome. Resume from an intact journal when the
destination answers.

## What exit 2 protects

Usage errors include an unknown scheme, a malformed source (`s3://` without a bucket or `az://ACCOUNT`
without a container), an option of another
source (`--anonymous` or `--seed-from` for Vercel Blob) and values outside the option’s range, such as `--sort-buffer` below 128 KiB.

Swath refuses a nonempty output without `--overwrite`, overwrite of a stranger’s directory, a new run over
interrupted work, an output equal to or above the local source, and replacement inside it. An existing
remote dataset or a destination overlapping the listed source also gives exit 2.
[Match the output refusal](../troubleshooting.md#the-output-directory-is-refused).

Other refusals include an S3 directory bucket, a B2 dataset destination, a hierarchical Azure prefix that
names no directory, and options an S3 folder walk or an Azure hierarchical listing cannot serve (versions,
seeding or key ranges). Switching identity on resume preserves the journal and parts and can record a new
`error.json` with class `refused` and `resumable` true. An initial output refusal, no interrupted run, or
an option fixed for the run leaves the destination alone.
[Match the resume refusal](../troubleshooting.md#the-resume-is-refused).

## What stopped progressing at exit 75

| Cause | What to inspect |
|---|---|
| `stuck_throttle` | The service kept throttling while progress stopped. |
| `stuck_timeouts` | Requests exceeded the request timeout. |
| `stuck_empty_chain` | Empty pages continued with fresh tokens beyond the first 1,024 consecutive pages. |
| `stuck_no_rows` | Other failing or hung requests, or a stopped pipeline. |
| `unreachable` | Nothing ever answered and connection attempts were refused, the host was unknown or there was no route. The grace is 30 seconds, capped at half a positive stall timeout. A run with no published part removes its journal and work files and writes no `error.json` (`resumable` false); the corrected command can run on the same `-o`. |

The ordinary watchdog warns at half of `--stall-timeout` (default 10 minutes). Azure’s namespace check can
reach a stall before listing begins.
[Diagnose the stall](../guide/troubleshoot-a-run.md#the-run-stops-as-stuck-exit-75).

## Signals and missing outcomes

After recording a graceful stop, Swath dies by the original signal on Linux and macOS. Shells report 129,
130 or 143. Python reports −1, −2 or −15 respectively. A shell loop sees the signal too. Windows returns
the numerical exit code. A forced exit following a signal follows the same rule.

Set a supervisor’s kill deadline above `--max-duration` plus 20 seconds. Swath gives a stopped run 15
seconds to finish and allows up to five more for forced-exit reporting. SIGKILL leaves no fresh outcome. A
Go panic or SIGQUIT can exit 2 with a stack dump and no report. A usage diagnostic can also exit 2 before
writing a report. A crash records no outcome: no `swath: outcome` line with `-v`, no `outcome` event, no report. After a kill or
crash, inspect the saved work before resuming.

## The outcome of record

Give each attempt a fresh `--report` path outside the output. Resume writes an external report only if
asked again. For a committed dataset, read `run.json`. An uncommitted attempt can leave `error.json` in
its output or work directory, beside the previous dataset during overwrite. It carries the class, code,
message, resumability and completeness. Status and stop source can be absent. A deadline, for
example, has `stop_source` set to `timebox`.

The nested `attempt` records `id` and `started_at`. When available, `run.id` identifies the listing across
resumes. Compare `attempt.id` in the error file with the fresh report. Two attempts may have the same exit
code and run ID. An old error file can survive a lock conflict or a failed write. Check
`outcome.unrecorded` for the reason. A later commit removes the error file, including on exit 3. With no
fresh report, an earlier attempt’s record cannot establish what happened.

## Example

Suppose a run in `inv` stopped before its journal header was durable. A resume cannot recover the original
command. This attempt records the failure beside the interrupted output and writes a fresh external report.
The command exits 1.

<!-- example: resume -->
```sh
swath resume inv --report attempt-1.json
```

<!-- example: message -->
```text
swath: the interrupted run stopped before recording its command; nothing was published: run swath list again with --overwrite
```

Read both records. Check that the external report has an attempt ID and that the error file names the
same attempt. Here the error has no run ID or status. The external report records a failed status.

<!-- example: outcome -->
```sh
jq -cs '.[0] as $report | .[1] | {
  same_attempt: ($report.attempt.id != null and .attempt.id == $report.attempt.id),
  report_status: $report.outcome.status, error_has_status: has("status"), error_has_run: has("run"),
  class, exit_code, complete, resumable
}' attempt-1.json inv/error.json
```

<!-- example: outcome-fields -->
```json
{"same_attempt":true,"report_status":"failed","error_has_status":false,"error_has_run":false,"class":"fatal","exit_code":1,"complete":false,"resumable":false}
```

Use the original listing command with a fresh destination, or choose `--overwrite` to discard the
interrupted output. [Read the full report schema](run-report.md#run-report) or
[inspect how Swath records a stop](../internals/run-lifecycle.md).
