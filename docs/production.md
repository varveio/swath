# Schedule a listing

<a id="run-on-a-schedule"></a>

Give each scheduled listing a new destination, cap the time spent on all its attempts, and switch readers only after checking what committed.

## Before you begin

Run the job under an identity with permission to list the source and write its output. Allocate space for both the new listing and any generation still serving readers. Keep each attempt's full report at a fresh path outside the dataset. See [Save a bucket listing](running.md).

<a id="the-nightly-command"></a>

<a id="a-healthy-run-report"></a>[Read the closing verdict](watch-a-run.md#when-the-run-ends). <a id="three-flags-on-a-small-runner"></a><a id="three-bad-patterns"></a>[Tune a constrained runner](guide/tune-a-run.md). <a id="disk-sizing"></a>[Estimate work disk space](size-a-run.md#disk-sizing).

## 1. Give the invocation a deadline

This example is the first night. It sends billable listing requests for `logs/` and writes local sorted Parquet and an external report. On later nights, use a new dated directory and [seed from the previous dataset](guide/repeat-a-listing.md) where supported. Avoid overlapping attempts on one output directory.

<!-- TestDocsBucketPages executes the bounded examples against local fixtures. -->
<!-- nightly-list:begin -->
```sh
swath list s3://bkt/logs/ -o inventory-2026-11-08 --report attempt-1.json --max-duration 6h --no-stats
```
<!-- nightly-list:end -->

Set the supervisor's kill deadline above the Swath deadline plus 20 seconds. After a stop Swath allows up to 15 seconds for work to stop, then records the outcome and exits. After exit 124, resume only within a separate budget of attempts or total time. A service can keep returning pages without bringing any attempt to completion.

## 2. Match the exit to this attempt

Use the process status and the report's `attempt.id` and `attempt.started_at`. Inside the output directory the outcome is in `run.json` after commit, otherwise in `error.json` when Swath could write one. SIGKILL can leave no fresh outcome. An older error describes the earlier attempt. For a resume, explicitly give a new external report path.

<!-- nightly-outcome:begin -->
```console
$ jq -c '.outcome | {class,exit_code,complete}' attempt-1.json
{"class":"ok","exit_code":0,"complete":true}
```
<!-- nightly-outcome:end -->

For an interrupt (129, 130 or 143), resume a journaled output. After 74, distinguish a full disk from a fixed spill cap. After 75, a stuck job gets one retry, an unreachable endpoint can require a corrected command, and an unresolved remote commit must be reconciled before cleanup. A second stuck attempt on the same output needs a person.

<a id="interrupted-then-resumed"></a><a id="on-a-preemptible-or-spot-machine"></a>[Recover the work directory on a replacement VM](guide/write-to-a-bucket.md#on-a-preemptible-or-spot-machine). <a id="what-is-left-behind"></a><a id="limits"></a>[Clean up abandoned uploads](guide/write-to-a-bucket.md#what-is-left-behind).

Exit 1 needs its cause fixed. Resume only if the outcome allows it. Exit 2 ordinarily means the command needs correcting. A runtime crash with exit 2 and no outcome or report needs the same recovery as a kill. [Supervisor action for every code](reference/exit-codes.md#what-a-supervisor-does-with-each-code)

<a id="resume-after-a-kill"></a><a id="where-things-are"></a>[Resume after a kill](resume-and-refresh.md). <a id="warm-start-for-repeat-listings"></a>[Seed the next listing](guide/repeat-a-listing.md).

## Check it worked

For this listing the attempt exited 0 and the manifest committed. Check its source, scope and coverage before handing the new directory to readers. A filesystem listing can commit partial coverage and exit 3. Accept it explicitly or fix access and list again. The commit removes `error.json` before writing `run.json`. If the latter write fails, `run_report_unwritten` warns on stderr and the manifest still records coverage.

<a id="writing-to-a-bucket"></a><a id="what-it-needs"></a>[Write the dataset to a bucket](guide/write-to-a-bucket.md#writing-to-a-bucket). <a id="what-appears-in-the-bucket-and-when"></a>[Check what readers can open](format/manifest.md#a-dataset-in-a-bucket).

## Next

[Seed the next listing](guide/repeat-a-listing.md) or [write it to a bucket](guide/write-to-a-bucket.md).
