# Progress file
<a id="the-progress-file"></a>

A dataset run writes `.swath/progress.json` in its local output directory, or in the local work
directory for a bucket destination. Read it to find out which phase this invocation has reached
and whether work is moving. The current schema has `progress_version` 1.

## Terminal and log progress

In a log, `--progress` appends plain lines every 30 seconds. Verbose mode also appends records. Setting `--progress-interval` (minimum one second) enables progress. Quiet mode suppresses automatic progress and ordinary warnings. Use `--no-progress` to disable progress everywhere. When rows go to the same terminal, `swath list` suppresses progress and refuses forced progress. The refusal exits 2 and says `--progress: the rows go to this terminal, where a progress line would break them; redirect stdout or write -o FILE`. Direct the rows to a file or dataset. A live total clears the line before drawing its table. Automatic color honors `NO_COLOR`.

## Identify the sample

Swath writes the file before it starts listing, then replaces it by atomic rename while it owns the
directory, normally every two seconds.
Reopen the path for each sample. Terminal progress samples the same counters. A monitor can use
`as_of` to distinguish a new sample with unchanged counts from a second read of the same file.

| Field | Meaning |
|---|---|
| `progress_version` | Schema version of this file. |
| `attempt_id`, `run_id` | Match these to the report's `attempt.id` and `run.id`. A resume starts a new attempt on the same run. The run ID becomes available when its output opens. |
| `source`, `source_resolved` | What this attempt lists, as the report's `invocation.source` (a local path is absolute), and, when it differs, the directory a local path's symbolic links led to as the listing started. `swath resume` reads both to keep its side files off an interrupted local source. Absent for a local path that is not UTF-8 or a held directory whose label is no absolute path, and in files from earlier versions. |
| `started_at`, `as_of`, `duration_ms` | Start of this invocation's listing, time of this sample, and elapsed milliseconds since the start. Timestamps use RFC 3339 UTC with six fractional digits. |
| `state` | `listing` includes verifying retained parts on resume. In `draining` the provider has finished and the ordering stage is handing on its remaining rows. In `publishing` the last part is written and the manifest is being committed. A committed dataset reaches `done`. An attempt that ends without its output reaches `failed`. |

A run that started listing writes a final sample before releasing the directory. An attempt refused
before listing leaves the previous sample in place. Check the attempt ID before acting on a final
state. A killed process leaves its last `listing`, `draining` or `publishing` sample, with an
`as_of` that stops advancing. Check the
[exit status and outcome](exit-codes.md#the-outcome-of-record) if samples stop.

## Rows, parts and liveness

| Field | Meaning |
|---|---|
| `rows_fetched` | Rows listed this attempt, including local directories and, in a versions listing, versions and delete markers. |
| `rows_emitted`, `rows_encoded` | Rows handed to the encoders and rows written into parts, respectively. |
| `parts_written`, `part_age_ms` | Parts published, and milliseconds since the last publication or since the start if none has published. |
| `rows_retained` | Rows kept from an earlier attempt on resume, excluded from `rows_fetched`. |
| `object_bytes` | Sum of object sizes accepted by the ordering stage so far, as in the report's `output.object_bytes`. Absent before listing, for a schema without sizes, or once an object has unknown size. |
| `verified_bytes`, `scanned_bytes` | Bytes of parts read to check them on resume (retained parts, and a claimed part whose journal record did not survive, measured so the resume can check that it reproduces it), and bytes of reused ordering certificates read before the segment's cut. |
| `advance` | Sum of `rows_fetched`, `rows_emitted`, `rows_encoded`, `parts_written`, `verified_bytes` and `scanned_bytes`. A rise means work moved in at least one phase. |
| `answered` | Requests that received usable answers, including empty pages. |
| `frontier`, `empty_chain_pages` | The frontier counts pages with entries, pages ending a chain and the first 1,024 consecutive empty continuing pages in a chain. Further empty continuing pages count in `empty_chain_pages` and still receive follow-up requests. |

Compare two samples from the same attempt. During verification, `advance` can rise before
`rows_fetched` moves. The watchdog follows `advance` plus `frontier` for sources that report
key-space progress. For other sources it uses `advance` plus `answered`. Part age alone cannot
tell you how much work a resume would repeat.

## Requests and resource use

| Field | Meaning |
|---|---|
| `http_attempts`, `retries` | HTTP attempts sent and retry-loop repetitions. A credential wait can cause a retry before any HTTP attempt. |
| `throttles`, `timeouts` | Throttle and timeout failures. Timeouts include credential waits before HTTP accounting starts. |
| `inflight`, `limit` | Current attempts in flight and adaptive concurrency limit (starts at `--workers`, falls when the service throttles). Diagnostic slow start begins at the smaller of 4 and `--workers`. The limit is 0 without a limiter. |
| `cost_usd`, `rate_per_1k_usd` | `http_attempts` priced at the service's reference list rate, and that rate per 1,000 attempts. Absent without a known tariff, including Azure Blob and custom endpoints. |
| `mutex_wait_ns`, `max_mutex_hold_ns` | Total wait and longest hold for the range engine's decision mutex, in nanoseconds. |

Each `peak_` member is its corresponding counter's high-water mark during this invocation.

| Field | Meaning |
|---|---|
| `order` | Optional object, present once the ordering stage starts. |
| `order.nodes`, `order.peak_nodes` | Outstanding ordering nodes. |
| `order.markers`, `order.peak_markers` | Spill markers. |
| `order.spill_readers`, `order.peak_spill_readers` | Open spill readers. |
| `order.spill_bytes`, `order.peak_spill_bytes` | Live spill bytes on disk. |
| `order.ahead_rows`, `order.peak_ahead_rows` | Rows listed but still waiting to be handed on, in memory or spilled. |
| `order.publish_waiters`, `order.peak_publish_waiters` | Workers still listing a range, waiting to publish rows against a full budget. |
| `order.admission_waiters`, `order.peak_admission_waiters` | Workers waiting to claim a queued range because the budget and spill space are in use. |
| `order.idle_workers`, `order.peak_idle_workers` | Workers with no queued range to list. |
| `order.spill_pressure_since` | Start of a wait on refused spill, present only while listing workers wait to publish or claim work. A wait that recurs within 30 seconds keeps its start. After two minutes Swath emits the [`spill_pressure` event](log-events.md). |
| `order.spill_max_bytes`, `order.spill_reserve_bytes` | Current spill cap and reserved free space (0 means no reserve). The default cap can rise when the disk grows. |

## Example

Suppose `media/` contains one four-byte file and one empty directory. This writes a listing to a
new sibling directory and prints five members of its final progress sample.

<!-- example: project -->
```sh
swath list media -q -o media-inventory
jq -S '{object_bytes, parts_written, rows_fetched, rows_retained, state}' media-inventory/.swath/progress.json
```

These members of the final progress sample count both entries and the bytes of the file. The
empty directory contributes one fetched row. This first attempt has no retained rows.

<!-- example: fields -->
```json
{
  "object_bytes": 4,
  "parts_written": 1,
  "rows_fetched": 2,
  "rows_retained": 0,
  "state": "done"
}
```

Use the [run report](run-report.md) for committed row counts across attempts, the
[manifest](../format/manifest.md) for publication and [Swath metadata](../format/swath-metadata.md#the-swath-extension)
for coverage. Even a committed listing can have unreadable entries. Read the coverage verdict
before using its counts as whole-source totals. The [run diagnostics](report-diagnostics.md) retain a sampled history after the attempt ends.
