# Run diagnostics

<a id="diagnostics"></a>

Read the `diagnostics` member of a [run report](run-report.md) to find where this attempt
spent time, memory or disk. Pin scripts that read it to a build. These fields can change
without a new `report_version`. Each table names the JSON object it describes. Brackets
mark array elements. For a live invocation, compare [progress samples](progress.md).

## Provider and throughput

<!-- report:begin -->
| Field in `diagnostics` | Meaning |
|---|---|
| `source.name`, `source.stats` | Provider and its own statistics. Named algorithm counters live under `stats.counters`. See the [counter definitions](../internals/counters.md). |
| `seed_ms` | Milliseconds from the range engine's first seed delimiter request until it produced tiles. Overlaps the start of listing. Absent when no seed ran. |
| `efficiency.keys_per_sec`, `efficiency.http_attempts_per_1k_rows` | Emitted rows per second of listing and source HTTP attempts per 1,000 fetched rows. The latter is null with no fetched rows. These measures apply to sources with request accounting. |

On S3, `diagnostics.source.stats.listing` is `range` or `tree`. Its `listing_reason` is
`default_range`, `explicit_range`, `explicit_tree`, `r2_endpoint` or `r2_compat`. Vercel
uses `tree` with `folded_cursor`. On Azure, `namespace` records the namespace determination.
A hierarchical namespace uses `tree`. See [S3 listing choices](../sources/s3.md#options-for-this-source)
and [Azure namespaces](../sources/azure.md).

For a filesystem, `vanished` counts entries that disappeared between reading the parent
and stat or directory open. `vanished_dirs` counts the subset with directory or unknown
type. Neither count makes coverage partial. The closing line mentions nonzero vanished
directories. On macOS, `firmlinks_counted_twice` is 1 when a walk of `/` opened
`System/Volumes/Data/` and warned, otherwise 0.

## Memory, disk and waits

| Field in `diagnostics.sort_buffer` | Meaning |
|---|---|
| `reason` | How Swath chose `invocation.sort_buffer_bytes`: `explicit`, `capacity_fraction` (1/16 of memory), `cap` (1 GiB), `minimum` or `unknown_fallback` (128 MiB when no limit was found). A count or `--no-sort` (`features.order` false) sorts nothing: the buffer is the one a sorted run would choose, and bounds nothing. |
| `memory_bytes`, `bound_by` | Least detected memory limit and its source (`physical`, `cgroup` or `go_memory_limit`). |
| `physical_bytes`, `cgroup_bytes`, `go_memory_limit_bytes` | Detected physical memory, cgroup and Go memory limits. |

A high-water mark measures the most held at once. A wait in nanoseconds summed over
several goroutines can exceed wall time. Compare the kind of wait with the peak number
of workers waiting there. A dry count does no ordering.

| Field in `diagnostics.resources` | Meaning |
|---|---|
| `rusage_available`, `peak_heap_live_bytes` | Whether CPU times and peak RSS are available, and peak live heap sampled every 100 ms. |
| `peak_buffered_bytes`, `peak_ahead_rows` | Peak reorder storage against the row budget, and peak rows listed but waiting for ordered handoff (in memory or spilled). |
| `free_disk_min_bytes` | Least free space sampled every second on the spill filesystem or, without a spill directory, the output filesystem. Absent without a measured disk, including totals and diagnostic counts. |
| `features`, `peak_nodes`, `peak_markers` | Policy switches and peak outstanding ordering nodes and spill markers. |
| `max_frontier_stuck_ns`, `frontier_wait_ns` | Longest interval without a handoff, and time the drainer waited for a worker listing the next required range. |
| `budget_wait_ns`, `encoder_wait_ns` | Summed waits for ordering budget and time waiting for an encoder. Encoder wait is absent without output. |
| `publish_wait_ns`, `peak_publish_waiters` | Workers still listing ranges but waiting to publish against a full budget, summed wait and maximum simultaneous waiters. |
| `admission_wait_ns`, `peak_admission_waiters` | Workers waiting to claim a queued range. Publish and admission wait together account for budget wait. |
| `idle_wait_ns`, `peak_idle_workers` | Workers with nothing queued to list, including read-ahead waits across the entire invocation. |
| `part_time_cuts`, `part_row_cuts` | Parts closed by time or row limit before reaching target size. Time cuts make boundaries depend on timing. |

## Spill and recovery

The spill object is absent when spill is off. Use the cap, reserve and refusal time together.
A run with one long refusal waited for space continuously. Several short refusals mean
space kept returning and filling again.

| Field in `diagnostics.resources.spill` | Meaning |
|---|---|
| `rows`, `bytes`, `ranges`, `frames` | Rows spilled, bytes written, ranges spilled and row frames written (excludes headers, capture and trailer frames). |
| `logical_bytes`, `format`, `decode_refused` | Size of uncoded keys and values, frame encoding (`delta` or `plain`, optionally `+zstd`), and frames refused for exceeding their declared decode storage. |
| `dir`, `fs_type`, `opens`, `peak_readers` | Spill directory, filesystem type where available, file-open attempts (including failures) and peak simultaneous read descriptors. Counts writes, read-cache misses, seals and recovered certificate replay. Resume certificate validation is excluded. |
| `peak_bytes`, `refused`, `refused_ns`, `refused_spells` | Peak live bytes, frames refused, total time between a refusal and returned file credit (including a still-open interval), and number of intervals that ended. |
| `max_by`, `start_max_bytes`, `max_bytes`, `reserve_bytes` | Cap source, initial cap, ending cap and free-space reserve. `spill_budget` is fixed. `disk` uses free space after reserve for a bucket output. `disk_half` uses half that space elsewhere, including streams. `none` means no cap. |
| `cap_raises`, `cap_rechecks`, `cap_recheck_raises` | Cap increases, free-space rechecks every two seconds while a disk cap holds listing back, and rechecks that increased it. |
| `read_handles.hits`, `read_handles.misses`, `read_handles.raced`, `read_handles.peak_open` | Read-cache hits, misses, misses whose open lost a race, and peak open cached descriptors. Includes leased and idle handles. |
| `read_handles.evictions.capacity`, `read_handles.evictions.retired`, `read_handles.evictions.truncated`, `read_handles.evictions.low_fd`, `read_handles.evictions.closed` | Handles closed at the cache limit, on retirement, after truncation, under descriptor pressure, or at closure. |
| `frame_bytes.p50`, `frame_bytes.p90`, `frame_bytes.p99`, `frame_bytes.max` | Encoded frame sizes in bytes. Percentiles are upper bounds of power-of-two buckets. Maximum is exact. |
| `frame_rows.p50`, `frame_rows.p90`, `frame_rows.p99`, `frame_rows.max` | Rows per frame, with the same percentile bounds and exact maximum. |
| `durable_off` | Reason durable spill is off on an otherwise eligible run. |

| Field in `diagnostics.resources.spill.durable` | Meaning |
|---|---|
| `slots`, `history`, `history_cap` | Certificate slot limit, ledger records and history limit. |
| `limit_bytes`, `limited_by` | Bytes underlying the limits (one slot per 64 KiB) and what bound them: `spill_cap`, `free_space` without a cap, `metadata` at 262,144 slots (from 16 GiB), or `fixed` when neither size is known. |
| `captured_ranges`, `capture_at`, `capture_pending_dropped` | Ranges captured, where capture began, and pending captures dropped before starting at a fence. |
| `no_slot`, `history_exhausted`, `metadata_exhausted`, `abandoned` | Captures limited by slots or history, seals refused at the metadata bound, and abandoned captures by reason. |
| `sealed_files`, `sealed_durable`, `flush_cycles`, `flush_ns`, `ledger_failed` | Sealed files, records known synced, number and total time of flushes, and whether the ledger failed. |
| `retained_bytes`, `peak_retained_bytes`, `retired`, `retire_deferred` | Current and peak retained bytes, certificates retired by reason, and retirements whose unlink was deferred. |

| Field in `diagnostics.resources.spill.durable.resume` | Meaning |
|---|---|
| `ledger_dropped_bytes`, `ledger_cut` | Ledger suffix discarded in bytes and whether the ledger was cut. |
| `accepted`, `accepted_bytes`, `rejected`, `orphans` | Certificates accepted and their bytes, rejections by reason and orphan files. |
| `replayed_rows`, `replay_skipped_rows`, `replayed_certificates`, `gaps`, `requests_saved_est` | Rows reused, rows skipped in replay, certificates replayed by drainer or segments, gaps to list and estimated listing requests saved. |

For how Swath validates a certificate, handles a corrupt or missing spill file and estimates
requests saved, see [durable spill](../internals/ordering.md#durable-spill).

## Ordered handoff and encoding

The drainer hands rows on in order. Its tail starts when the provider finishes. Its read,
decode and wait timers accumulate over the whole attempt. Some timers include the work
of another timer, so adding them can count time twice.

| Field in `diagnostics.resources.drain` | Meaning |
|---|---|
| `tail_ns`, `worker_idle_after_provider_finished_ns` | Provider finish to final handoff, and workers' summed idle time after provider finish. |
| `replay_read_ns`, `replay_decode_ns`, `ahead_wait_ns` | Drainer time reading spill frames itself (including decode), time decoding and time waiting for a frame being read ahead. |
| `order_check_ns`, `sink_write_ns` | Time checking global order and handing batches to the sink (including encoder wait). |
| `writer_before_provider_finished.parts`, `writer_before_provider_finished.rows` | Parquet parts and their rows published by provider finish. A publication at the boundary can fall on either side. Absent when listing never finished or without Parquet output. |
| `writer_before_provider_finished.encode_ns`, `writer_before_provider_finished.output_ns` | Encoder time on those batches encoding and writing to part files or uploads. |
| `read_ahead.frames`, `read_ahead.rows`, `read_ahead.drainer_frames`, `read_ahead.unplanned_frames` | Frames and rows read by idle workers, planned frames the drainer took over unread and frames it reached without a plan. |
| `read_ahead.drainer_waits`, `read_ahead.capped_waits`, `read_ahead.read_ns`, `read_ahead.decode_ns`, `read_ahead.max_reads` | Drainer waits for frames, worker waits on budget, workers' read time (including decode), decode time and concurrent read cap. |
| `encoders_at_start`, `encoders_after_listing`, `encoder_admission` | Counts admitted at start and after listing, and the decision (`provider_finished`, `explicit`, `at_cap` or `not_reached`). |
| `encoder_allowance_bytes`, `encoder_writer_bytes`, `encoder_upload_bytes` | Encoder allowance (1/16 of memory before capping, independent of `--sort-buffer`), and one encoder's writer and upload memory. |
| `encoders_at_start_bound_by`, `encoders_after_listing_bound_by` | `memory`, `cpu`, `descriptors`, `minimum` or `explicit`. The initial bound remains if the count did not rise. |

| Field in `diagnostics.resources.drain.segments` | Meaning |
|---|---|
| `reason`, `segments`, `workers`, `rows`, `max_rows`, `seam_checks` | Why parallel replay engaged or did not, segments written, workers used, total rows, largest segment in rows and boundaries checked. |
| `time_ns`, `max_time_ns`, `plan_ns` | Summed segment time from open to close, longest segment and time to plan the cuts. |
| `read_ns`, `decode_ns`, `write_ns`, `deferred_rows` | Time reading frames (includes decode), decoding and handing batches to parts. A boundary moves past deferred rows to keep each version group together. |
| `max_workers`, `workers_by`, `per_worker_bytes`, `free_bytes`, `tree_bytes` | Worker cap and limiting resource, maximum budget per worker, available segment budget and budget already held by the tree at planning. |
| `budget_waits`, `budget_wait_ns`, `peak_held_bytes` | Worker waits for row budget, their total time and peak bytes held beside the tree. |
| `durable_files_read`, `durable_boundaries`, `certificates_read`, `certified_rows`, `certificate_scan_ns` | Durable files read, cuts inside their frames, reused certificates replayed, their rows and planning time scanning them before the cut. |

The frontier window applies only to a plan from a counted prior. A tile represents a key
range with an expected row count. The window limits work ahead of ordered output.
See [the frontier window](../internals/ordering.md#the-frontier-window).

| Field in `diagnostics.resources.window` | Meaning |
|---|---|
| `tiles`, `forced`, `grown`, `rows`, `bound_by` | Admitted tiles, forced admissions past a refusal, tiles whose rows reached four times the prior's, last window size in rows and its bound (`rows` for the 8M target, `set` for the diagnostic override, `spill_cap` or `budget`). |
| `waits`, `wait_ns`, `peak_waiters`, `plan_wait_ns` | Worker waits by refusal (`rows`, `spill`, `growth`), summed wait, peak waiters and drainer time waiting for the prior to be read. |
| `peak_tiles`, `peak_credit_rows`, `peak_retained_bytes` | Peaks for tiles held, charged rows and memory plus live spill bytes held at admission. |
| `spill_rows`, `peak_behind_bytes`, `evicted`, `wakes` | Mean charged rows at spill-gate refusals including forced admissions, peak drained spill awaiting unlink, drained certificates evicted while live spill exceeded half the cap, and durable-spill wakes by path (`spill`, `read_ahead`, `read_ahead_share`). |

## Text output and terminal totals

| Field in `diagnostics.text` | Meaning |
|---|---|
| `sink_wait_ns`, `output_wait_ns`, `formatters` | Ordering time in the text sink, time handing bytes to the compressor or output, and number of formatters. With one formatter the sink includes formatting and output wait. |
| `compressor.bytes_in`, `compressor.bytes_out`, `compressor.jobs`, `compressor.jobs_reason` | Uncompressed input bytes, compressed output bytes, compression jobs and what set them (`cores`, `encoder_allowance`, `encoders`, `gzip`). Absent without compression. |

| Field in `diagnostics.totals_view` | Meaning |
|---|---|
| `runs`, `completed`, `remembered`, `dropped` | Stretches of rows read, prefixes or objects complete inside one stretch (or a finished local directory), and those remembered or dropped. The view keeps the largest 100 of each depth and those with hard links. |
| `pruned`, `partial` | Previously remembered entries displaced by 100 larger peers, and entries cut by a range boundary and summed across stretches. |
| `depth_kept`, `lowered` | Deepest level kept after exceeding `output.totals.max_prefixes`. Otherwise −1 and false. This object appears only when the [terminal view](../totals.md#the-view) was drawn. |

## History and profiles

History holds at most 300 samples (about 30 KB), from listing start through the final
sample. It is absent if listing never began. Initially Swath keeps a sample every second.
On filling the history, it keeps every other sample and doubles the interval.

| Field in `diagnostics.history` | Meaning |
|---|---|
| `interval_ms` | Spacing of retained periodic samples in milliseconds. |

| Field in `diagnostics.history.samples[]` | Meaning |
|---|---|
| `at`, `rows_fetched`, `rows_emitted`, `rows_durable` | Sample time, fetched rows before filtering, rows handed on and rows in journaled or committed parts including retained ones. |
| `http_attempts`, `inflight`, `limit` | Attempts sent, current in-flight requests and current adaptive limit (0 without a limiter). |
| `spill_bytes`, `free_disk_bytes`, `rss_bytes` | Live spill, free bytes on the output or spill filesystem if measured, and current resident bytes (Linux only). |

Swath records development phase profiles when `SWATH_CPUPROFILE` or `SWATH_MEMPROFILE`
is set. At commit, `run.json` can still show planned tail and exit profiles. An external
report written as the process ends has their final status. See [phase profiles](../internals/diagnostics.md#phase-profiles).

| Field in `diagnostics.profiles` | Meaning |
|---|---|
| `phase_boundary_at`, `cpu_cut_delay_ns`, `cpu_gap_ns` | Logical listing/tail boundary (the provider-finished timestamp follows microseconds later), delay before stopping the listing CPU profile and unprofiled gap before the tail CPU profile. No boundary if listing never finished. |
| `mem_profile_rate` | Bytes allocated per memory sample, 0 for none. |

| Field in `diagnostics.profiles.files[]` | Meaning |
|---|---|
| `kind`, `path`, `status`, `error` | `cpu_listing`, `cpu_tail`, `mem_listing` or `mem_exit`, file path, status (`planned`, `written`, `failed`) and error for a failed write. |

<!-- report:end -->

## Example

With one four-byte file and one empty directory in `media/`, save a listing in a fresh sibling
directory. This projection checks which source ran, what chose the buffer size and how many
rows were durable in the final history sample.

<!-- example: project -->
```bash
swath list media -q -o media-inventory --sort-buffer 16MiB
jq -c '.diagnostics | [.source.name,.sort_buffer.reason,.history.samples[-1].rows_durable]' media-inventory/run.json
```

<!-- example: result -->
```json
["local","explicit",2]
```
