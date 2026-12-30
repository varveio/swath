# Log events

With `--log-format json`, Swath writes stderr as one JSON object per line and nothing else: no redrawn
progress line, no color and no closing lines (the `outcome` event and `--report` stand for it).

`--log-format` is taken by every command, anywhere on the line before `--`, and again by `swath resume`. A
command line refused before the run starts (an unknown option, a bad value, a refused destination) still
reports in the format it names; for a line that does not parse, that is best effort.

## Event envelope

The envelope has no schema version. Match the `event` name and a warning's `code` in
scripts. A progress event carries the live sample's own `progress_version`.

Each object has `ts` (RFC 3339 in UTC with six fraction digits, `2026-11-10T12:00:00.000000Z`), `level` (`debug`,
`info`, `warn`, `error`), `event`, `attempt_id` (the report's `attempt.id`, once a run has one), `run_id` (the
report's `run.id`, once the run has opened its output: the same for a run and its resumes), `msg` (the text line's
words), then the event's fields. Wherever an event has a `cause`, it is a label from a fixed vocabulary; the
free text is in `error`. Counts of HTTP attempts are `http_attempts`, as in the [run report](run-report.md).

## Event names

| Event | Level | Fields |
|---|---|---|
| `start` | `info` (`-v`) | `source` (as the report's `invocation.source` and the manifest's `source.uri` spell it: a local path absolute), `mode` (what the run writes: `rows` on stdout, a text `file`, a `dataset`, `totals`, or a `count`), `destination` (the path, `-` for stdout, or absent for a count) |
| `progress` | `info` | the progress snapshot's fields, as `.swath/progress.json` has them (`state`, `rows_fetched`, `http_attempts`, `duration_ms`, ...: [Progress file](progress.md)), but for its ids, which the envelope carries, and `source` and `source_resolved` (`start` has the source) |
| `warning` | `warn` | `code` (below), then for some codes: a persistent failure's `host`, `cause` (as a `request` event's), `error` and `http_attempts`; unreadable entries' `unreadable` (their count) and `samples`; a goroutine dump's `stacks` (a run without an output directory, or with `-v`) |
| `request` | `debug` (`-vv` failed, `-vvv` all) | `op` (the method), `host`, `path` (the listing's own query parameters, such as `prefix`, as sent; every other parameter, name and value, shown as `[redacted]`), `status` (absent without an answer), `cause` (a failed exchange's: `http_STATUS` for an answer of 400 or more; without an answer `unreachable` (the connection refused, its host not found or unroutable), `timeout` or `connection`), `error` (without an answer, the transport's), `latency_us` |
| `retry` | `debug` (`-vv`) | `host` and `path` (the attempt's request, redacted as a `request` event's), `try` (the call's attempt, from 1), `status`, `code` (the provider's), `cause` (the failure's label, the vocabulary of the report's `outcome.cause`: `throttle`, `timeout`, `auth`, ..., `other`), `error`, `retry`, `wait_ms` |
| `dataset` | `info` (without `-v`; not with `-q`) | `swath du --from-dataset`: the dataset the totals are read from, as the JSONL rows' `dataset` member has it ([Output](du-rows.md#du-rows)): `path`, `source`, `schema_id`, `listing_started_at`, `listing_finished_at`, `complete`, `stop_reason`, `unreadable`, `filters`, `exclusions` |
| `read` | `info` (`-v`) | `swath du --from-dataset`: `rows` read under the prefix, `filtered` (dropped by the filters), `columns` read besides the key, and SeekParquet's `parts_opened`, `source_reads` and `source_bytes`, plus the size measure `primary` and its `primary_reason` |
| `spill_pressure` | `error` (not with `-qq`) | a sorted run's listing has waited on a full spill cap for 2 minutes, and every 30 minutes while it waits ([three bad patterns](../guide/tune-a-run.md#three-bad-patterns)): `since` (when the wait began), `spill_bytes`, `spill_max_bytes`, `spill_reserve_bytes`, `output_rows_per_s` (rows handed to the output a second since the wait began or the previous event); the message's remedy is growing the disk with the default cap, which follows it, and a resume with more with a `--spill-budget` |
| `outcome` | `info`, `error` on failure | `class`, `exit_code`, `resumable`, `cause`, and the report's `status`, `complete`, `stop_reason` and `unreadable` ([Run report](run-report.md)), so a partial output (exit 3: the output is incomplete; in a listing, entries could not be read) tells its reason without parsing `msg`. `msg` is the class on success, else the error (a credential refusal's one line, with `-v` its whole cause: [troubleshooting](../troubleshooting.md#credentials-could-not-be-loaded)) |

Names and messages from the source (a local path, a key, a provider's error, a dataset's recorded source) are
untrusted, and a line is never a place to forge another. In text, a control character (C0, DEL, C1), U+2028,
U+2029, a bidirectional control and each byte that is not valid UTF-8 is written as a visible escape (`\n`,
`\x1b`, `\xff`, `\u2028`) and every other character stays as it is; a backslash is not doubled, so a Windows
path reads as it is. JSON preserves the string using escapes such as `\n` and `\u2028`. Bytes that are not
valid UTF-8 read back as U+FFFD (the rows' `_base64` members carry the exact bytes: [Output](text-rows.md#jsonl)).

## Warning codes

Match the `code` field when processing a warning. Its message includes details specific to
the current attempt.

| Code | Meaning |
|---|---|
| `request_failures` | Requests have failed with one cause for 10 seconds without a usable answer. The warning repeats at most once a minute while this continues. |
| `no_progress`, `stuck`, `stacks` | Half the stall timeout elapsed with no progress, the full timeout stopped the run, or a goroutine dump was captured. |
| `unreadable`, `directory_too_large` | Entries could not be read, or a local directory exceeded the in-memory sort limit and was left out. |
| `forced_exit`, `outcome_unrecorded` | Shutdown exceeded its grace period, or the attempt's outcome could not be recorded in `error.json`. |
| `report_unwritten` | `swath resume --report FILE` left an existing FILE as it is: it cannot tell what the run listed, so FILE could be one of its source's files. |
| `trace_unwritten`, `profile_unwritten` | Could not write the requested trace or development profile. |
| `prefix_not_found`, `coverage_unknown` | No key under the live or saved prefix, or a saved manifest lacks a coverage verdict for the totals. |
| `anonymous_credentials_ignored`, `tls_unverified` | Anonymous listing ignored credentials in the environment, or certificate verification was disabled. |
| `namespace_unread`, `firmlinks_counted_twice` | Azure's namespace could not be established and Swath listed it as flat, or a macOS walk of `/` opened `System/Volumes/Data/`. |
| `lock_unenforced`, `unresumable_not_marked` | The platform cannot enforce the output lock, or the journal could not record that a resume must be refused. |
| `durable_spill_off`, `spill_not_removed`, `spill_in_memory` | Durable spill could not start (a crash requires relisting), spill cleanup failed, or spill uses a memory filesystem such as tmpfs or ramfs. |
| `seed_from_cuts_refused`, `seed_from_unavailable`, `seed_from_unused` | A prior dataset's cuts were refused (Swath uses its key page index), resume proceeds without the unavailable prior, or the run lists the includes' prefixes one by one, without a prior. |
| `encoders_limited` | Requested encoders or compression jobs exceed the estimated memory or descriptor capacity. |
| `run_report_unwritten`, `cuts_unwritten` | The dataset committed, but its run report or cut file could not be written. |
| `commit_marker_unwritten`, `aftermath_unfinished` | The bucket dataset committed, but the local commit record, orphan cleanup or report is unfinished. |
| `source_files_skipped` | `swath import listing` left out what its directory holds besides `.parquet` files. The message names up to five; the `--report` file's `skipped` has all. |
| `replaced_not_removed` | Overwrite installed the replacement. Files of the old dataset could not be removed. |
| `tree_listing`, `range_listing_unordered` | R2 endpoint or compatibility mode selected the folder walk, or a diagnostic invocation (or its resume) used key ranges on unordered R2 results. See [Cloudflare R2](../sources/s3-endpoints.md#cloudflare-r2). |

## Delivery

The verbosity options gate the events as they gate the text lines: `start` needs `-v`, `request` events `-vv`
or `-vvv`, and progress records `-v` or `--progress`; they come every `--progress-interval` (30 seconds by
default) whether or not stderr is a terminal. The `outcome` event ends every run and every failure unless
`-qq` is given.

A stderr that does not drain never holds the run. Warnings and errors are kept in a bounded queue of their own;
progress records and request events are dropped first. The final `outcome` event is written before the queued
request events. What was dropped is counted in the report's `requests.log_dropped`.

## Example

This lists a local directory into a fresh sibling and captures the JSON events in a new log
file. Print each event name and check whether the outcome reports complete coverage.

<!-- example: project -->
```bash
swath list media -o media-inventory --log-format json -v --no-progress 2> swath.log
jq -c 'if .event=="outcome" then {event,class,exit_code,complete} else {event} end' swath.log
```

<!-- example: result -->
```json
{"event":"start"}
{"event":"outcome","class":"ok","exit_code":0,"complete":true}
```

The following catalog shows each event once, with fixed timestamps and IDs. The events
illustrate different invocations and outcomes.

<!-- events:begin -->
```json
{"ts":"2026-11-10T12:00:00.000000Z","level":"info","event":"start","attempt_id":"5f0c2a9e4b1d4c3a8e7f6a5b4c3d2e1f","run_id":"0d4e8f6a2b1c4d3e9f8a7b6c5d4e3f2a","msg":"listing s3://bucket/logs/ to stdout","source":"s3://bucket/logs/","mode":"rows","destination":"-"}
{"ts":"2026-11-10T12:00:00.000000Z","level":"info","event":"progress","attempt_id":"5f0c2a9e4b1d4c3a8e7f6a5b4c3d2e1f","run_id":"0d4e8f6a2b1c4d3e9f8a7b6c5d4e3f2a","msg":"listing · 120,000 objects · 1.15 GiB · 1m00s elapsed · 2,000 keys/s (avg 2,000) · 8 in flight · 122 API calls","progress_version":1,"state":"listing","rows_fetched":120000,"rows_emitted":0,"rows_encoded":0,"parts_written":0,"verified_bytes":0,"scanned_bytes":0,"advance":120000,"answered":121,"frontier":121,"empty_chain_pages":0,"throttles":0,"timeouts":0,"rows_retained":0,"object_bytes":1234567890,"http_attempts":122,"retries":1,"inflight":8,"limit":64,"mutex_wait_ns":0,"max_mutex_hold_ns":0,"started_at":"2026-11-10T11:59:00.000000Z","as_of":"2026-11-10T12:00:00.000000Z","duration_ms":60000,"part_age_ms":60000}
{"ts":"2026-11-10T12:00:00.000000Z","level":"warn","event":"warning","attempt_id":"5f0c2a9e4b1d4c3a8e7f6a5b4c3d2e1f","run_id":"0d4e8f6a2b1c4d3e9f8a7b6c5d4e3f2a","msg":"S3 127.0.0.1:9: connection refused (retrying; 11 attempts; the run stops as stuck after 10m0s without progress)","code":"request_failures","host":"127.0.0.1:9","cause":"connection","error":"connection refused","http_attempts":11}
{"ts":"2026-11-10T12:00:00.000000Z","level":"debug","event":"request","attempt_id":"5f0c2a9e4b1d4c3a8e7f6a5b4c3d2e1f","run_id":"0d4e8f6a2b1c4d3e9f8a7b6c5d4e3f2a","msg":"request GET acct.blob.core.windows.net/c?comp=list&[redacted]&prefix=logs%2F&restype=container&[redacted]&[redacted]: 200 (42ms)","op":"GET","host":"acct.blob.core.windows.net","path":"/c?comp=list&[redacted]&prefix=logs%2F&restype=container&[redacted]&[redacted]","status":200,"latency_us":42000}
{"ts":"2026-11-10T12:00:00.000000Z","level":"debug","event":"retry","attempt_id":"5f0c2a9e4b1d4c3a8e7f6a5b4c3d2e1f","run_id":"0d4e8f6a2b1c4d3e9f8a7b6c5d4e3f2a","msg":"attempt 2 acct.blob.core.windows.net/c?comp=list&[redacted]&prefix=logs%2F&restype=container&[redacted]&[redacted] failed (throttle): 503 SlowDown: Please reduce your request rate.; retrying in 400ms","host":"acct.blob.core.windows.net","path":"/c?comp=list&[redacted]&prefix=logs%2F&restype=container&[redacted]&[redacted]","try":2,"status":503,"code":"SlowDown","cause":"throttle","error":"503 SlowDown: Please reduce your request rate.","retry":true,"wait_ms":400}
{"ts":"2026-11-10T12:00:00.000000Z","level":"info","event":"dataset","attempt_id":"5f0c2a9e4b1d4c3a8e7f6a5b4c3d2e1f","run_id":"0d4e8f6a2b1c4d3e9f8a7b6c5d4e3f2a","msg":"totals of the dataset logs-inventory, not a live listing: s3://bucket/logs/ as listed 2026-11-08T10:00:00Z (2 days ago); complete","path":"logs-inventory","source":"s3://bucket/logs/","schema_id":"swath/s3-objects/v1","listing_started_at":"2026-11-08T10:00:00.000000Z","listing_finished_at":"2026-11-08T10:00:00.000000Z","complete":true,"stop_reason":"end_of_scope","unreadable":0,"filters":[],"exclusions":[]}
{"ts":"2026-11-10T12:00:00.000000Z","level":"info","event":"read","attempt_id":"5f0c2a9e4b1d4c3a8e7f6a5b4c3d2e1f","run_id":"0d4e8f6a2b1c4d3e9f8a7b6c5d4e3f2a","msg":"read 120,000 rows of logs-inventory (0 dropped by the filters), the key and size, last_modified: 1,048,576 bytes in 9 reads; totals by size (object_store)","rows":120000,"filtered":0,"columns":["size","last_modified"],"parts_opened":2,"source_reads":9,"source_bytes":1048576,"primary":"size","primary_reason":"object_store"}
{"ts":"2026-11-10T12:00:00.000000Z","level":"error","event":"spill_pressure","attempt_id":"5f0c2a9e4b1d4c3a8e7f6a5b4c3d2e1f","run_id":"0d4e8f6a2b1c4d3e9f8a7b6c5d4e3f2a","msg":"spill cap too small: listing has waited on the output for 2m0s: the spill cap cannot hold the rows listed ahead of it (spill 91.0 GiB, cap 91.0 GiB, free-space reserve 1.00 GiB); the output writes 9,800 rows/s; the cap follows the spill disk: grow the disk, or free space on it, and listing continues, or let it run: it finishes, slowly","since":"2026-11-10T11:58:00.000000Z","spill_bytes":97710505984,"spill_max_bytes":97710505984,"spill_reserve_bytes":1073741824,"output_rows_per_s":9800}
{"ts":"2026-11-10T12:00:00.000000Z","level":"error","event":"outcome","attempt_id":"5f0c2a9e4b1d4c3a8e7f6a5b4c3d2e1f","run_id":"0d4e8f6a2b1c4d3e9f8a7b6c5d4e3f2a","msg":"stuck: no progress within the stall timeout (stuck_no_rows)","class":"stuck","exit_code":75,"resumable":true,"cause":"stuck_no_rows","status":"failed","complete":false}
```
<!-- events:end -->
