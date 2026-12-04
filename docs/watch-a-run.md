# Watch a listing

<a id="watch-and-tune-a-run"></a>

Find out whether your listing is still moving, how much work a resume can keep, and whether readers have a committed result.

## Before you begin

A dataset run keeps its progress file in the local output directory, or in the work directory for a bucket destination. The example uses `media-inventory` from [Your first inventory](first-inventory.md) and `jq`. For a running job, open a second terminal.

<a id="is-the-run-making-progress"></a>

## 1. Follow the current attempt

On a terminal the progress line redraws on stderr every second. Read the phase first. During `listing` the count includes rows seen this attempt. During `verifying` a resume reads saved parts and shows bytes checked. Recovered rows appear separately. Other fields show size, elapsed time, current and average rate, parts written, requests in flight, calls sent and estimated request cost where a tariff is known. A narrow terminal drops fields from the right. There is no known total for a percentage.

In a log, `--progress` appends plain lines every 30 seconds. Verbose mode also appends records. Setting `--progress-interval` (minimum one second) enables progress. Quiet mode suppresses automatic progress and ordinary warnings. Use `--no-progress` to disable progress everywhere. When rows go to the same terminal, `swath list` suppresses progress and refuses forced progress. The refusal exits 2 and says `--progress: the rows go to this terminal, where a progress line would break them; redirect stdout or write -o FILE`. Direct the rows to a file or dataset. A live total clears the line before drawing its table. Automatic color honors `NO_COLOR`.

<a id="the-progress-file"></a>

## 2. Compare successive samples

<!-- example: progress -->
```sh
jq -c '{state,rows_fetched,rows_retained,parts_written,object_bytes}' media-inventory/.swath/progress.json
```

<!-- example: sample -->
```json
{"state":"done","rows_fetched":5,"rows_retained":0,"parts_written":1,"object_bytes":20}
```

Here the first attempt finished and wrote one part. While a run is active, reopen the file for each sample and compare `attempt_id` and `as_of`. A rising `advance` means rows, retained-part verification, spill reads or writing moved. An early slow range can hold parts at zero while later rows accumulate in memory or spill. A count with `swath du` has no ordered writer to wait for.

One recorded five-second anonymous whole-bucket listing of NOAA in us-east-1 illustrates this delay. Three seconds in, a 150-column terminal showed 2,026,002 objects, 69.2 TiB, 64 requests in flight and 2,095 calls. At the deadline it had listed 3,603,746 objects and saved zero rows. A separate two-second sample showed 1,441,002 objects and zero parts. The transcripts give the displayed rates and available command details. [Five-second run and matching progress file](https://github.com/varveio/swath/blob/d8a46a856b160d9bbe8cb92e6ffc236f827e5665/docs/watch-a-run.md#is-the-run-making-progress) · [Separate progress sample](https://github.com/varveio/swath/blob/d8a46a856b160d9bbe8cb92e6ffc236f827e5665/docs/running.md#while-it-runs)

Repeated failed requests can raise the API-call count without advancing the listing. A rising part age alone is inconclusive. Read the [progress fields and liveness counters](reference/progress.md).

<a id="when-the-run-ends"></a><a id="a-healthy-run-report"></a>

## 3. Read the closing verdict

The closing line on stderr gives the verdict, rows, bytes, elapsed time and output. From two seconds it also gives the rate. The next line suggests how to inspect or resume the result. For a stopped run, `saved` counts rows in published parts, while `listed` describes this attempt. A successful commit can include earlier attempts' rows.

A downstream reader closing a pipe early suppresses the default closing lines. Otherwise closing lines appear for runs over 1.5 seconds, runs that write output (including an empty dataset), and incomplete runs. A refusal before listing may print only its error. Quiet mode and `--no-stats` suppress closing lines. With `--stats` you also get calls, mean and peak in flight, throttles and retries where present, the available cost estimate and peak RSS.

| Verdict on stderr | Exit | Next action |
|---|---:|---|
| `complete` | 0 | Read the saved scope and filters. |
| `partial: N unreadable entries` | 3 | Fix access and list again for complete coverage. |
| `stopped: --max-duration reached` | 124 | Resume within the time budget. A plain resume keeps the recorded deadline. |
| `stopped: no progress within --stall-timeout` or `stopped: the endpoint cannot be reached` | 75 | Inspect the cause and whether the attempt is resumable. |
| `stopped: the bucket commit is unresolved` | 75 | Keep all parts and [reconcile the commit](guide/write-to-a-bucket.md#interrupted-then-resumed). |
| `stopped: --spill-wait-timeout reached` or `stopped: the disk is full` | 74 | Increase available space or the fixed spill cap. |
| `interrupted`, `interrupted: SIGTERM`, `interrupted: SIGHUP` | 130, 143, 129 respectively | Resume a journaled run. |
| `failed` | 1 | Read the last error and fix its cause. |
| Command or output refused before listing | 2 | Correct the command or output location. |

## Check it worked

<!-- example: report -->
```sh
jq -c '{class:.outcome.class,complete:.outcome.complete,rows:.output.rows_committed}' media-inventory/run.json
```

<!-- example: verdict -->
```json
{"class":"ok","complete":true,"rows":5}
```

The report confirms the five rows committed. On a separate anonymous listing of `s3://noaa-gestofs-pds/stofs_2d_glo.20230113/` in us-east-1, the report recorded 5,252 rows, 32 HTTP attempts, zero throttles, peak RSS of 63,320,064 bytes and 968 ms wall time. The closing line rounded that to 1.0 s. [Original command, progress and report projection](https://github.com/varveio/swath/blob/d8a46a856b160d9bbe8cb92e6ffc236f827e5665/docs/watch-a-run.md#when-the-run-ends)

Check the manifest's filters, exclusions and unreadable count before using the totals. For a failed attempt, consult its external report or current `error.json`. [Read the outcome of record](reference/exit-codes.md#the-outcome-of-record)

## Next

- <a id="throttling"></a><a id="short-of-memory-or-disk"></a><a id="memory"></a><a id="disk"></a><a id="three-flags-on-a-small-runner"></a><a id="three-bad-patterns"></a>[Tune the constrained resource](guide/tune-a-run.md) if the limiter falls, RSS approaches available memory, or spill blocks listing.
- [Resume an interrupted listing](resume-and-refresh.md) or [interpret the final report](reference/run-report.md).

## To move: docs/guide/troubleshoot-a-run.md

### Is the run stuck

At zero rows per second, look for `retrying:` and its cause. At half the stall timeout Swath warns. At the full timeout (default ten minutes), exit 75 records the cause in the report and, for a journaled attempt, in `error.json`. Keep `.swath/stacks-stuck.txt`. A newly published part resets the clock even if all requests are hanging. Empty continuing pages count only up to the per-chain frontier allowance. [Progress counters](reference/progress.md)

In the recorded loopback example the service stopped answering after a second and a half. The run used `--stall-timeout 1m` and `--progress --progress-interval 15s`. At 30 seconds a part restarted the clock. The final error was `swath: stuck: no progress within the stall timeout (stuck_timeouts); every request was failing: S3 127.0.0.1:19424: context deadline exceeded (192 attempts)`. The linked record preserves the complete warning, dump and closing lines with their timestamps, counts and recovery command. [Original stall transcript](https://github.com/varveio/swath/blob/d8a46a856b160d9bbe8cb92e6ffc236f827e5665/docs/watch-a-run.md#is-the-run-stuck)

Resume once. If it sticks again on the same output, keep the dump and report and [report the problem](troubleshooting.md#reporting-a-problem). Raise the timeout for a service with known long gaps. Other causes are `stuck_throttle`, `stuck_empty_chain` and `stuck_no_rows`. If nothing has ever answered and every connection is refused, unroutable or the host unknown, Swath stops after 30 seconds or half the configured timeout, whichever comes first. Timeouts and resets wait for the full timeout. Check the [unreachable endpoint remedy](troubleshooting.md#the-endpoint-cannot-be-reached).
