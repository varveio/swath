# Run report

<a id="run-report-and-progress-file"></a>

Use the run report to decide whether this invocation succeeded and how many rows its
dataset committed. Swath writes `run.json` beside a committed local dataset. Request
`--report FILE` for an external record on success or failure, or `--report -` for stdout
when it carries no rows. Give each attempt its own report path. For publication and scope,
read the [selected manifest](../format/manifest.md) and its [coverage](../results.md).

## Report destination

The following refusals exit 2 before listing. A report cannot name a directory, the text
output file, a file that another option names for the command to read (`--s3-credentials-file`, `--seed-from`)
or another dataset's interior. Another spelling or a link to the file is the same file. Inside this run's output it must be an ordinary
name directly in the root. Swath reserves `manifest.json`, `CURRENT`, `manifests/`, `patches/`,
`data/`, `run.json`, `error.json`, `cuts.txt`, `commit.json`, `.swath/` and earlier layouts'
entries, ignoring case. The report's parent must exist unless it is the output directory Swath creates.
With `--report -` where stdout carries rows, Swath refuses the command and prints nothing on stdout.

Swath refuses (exit 2, before writing) a report at the local source itself or at an existing regular file or symlink inside it,
including inside the output directory. This applies to every local operand, including
`file://` URLs and extra operands on a refused command. New names are allowed. Resume checks
the recorded source even on an already committed dataset, and after an interrupted local run.
Where nothing tells it what the run listed (a text output, a run an earlier version left, a
damaged progress file), it leaves an existing file as it is, without a report, and warns
(`report_unwritten`). Its message and exit code stay the same, but a resume that would exit 0 exits 1: the file there can
be an earlier attempt's report. A new name is still written.

Swath renames a temporary file over a regular report file. It writes directly to devices,
descriptors and named pipes, so `/dev/stderr` can carry a report while stdout carries rows.
A descriptor leading to a protected source file or a stream to a multiply linked regular
file is refused. Failure to write the final report exits 1. See [side path checks](../internals/run-lifecycle.md#side-paths).

## Identity and invocation

<!-- report:begin -->
Version 1 covers the stable core. A change to its contract requires a new version.
[Run diagnostics](report-diagnostics.md) follow the implementation and can change in any release.
Durations use integer units named in the field. Times use UTC RFC 3339 with six fractional
digits, including in the manifest, journal, progress and log events, and the strings sort as the times do,
for UTC years 0000 to 9999. Swath's own clock stays within them; a time from the source,
`output.totals.max_last_modified`, outside them is written as `-0001-…` or `10000-…`. An S3 Inventory
import's `origin.creation_timestamp` keeps the report's milliseconds with trailing zeros dropped, so it need
not sort as a string.
Distinguish an absent
measurement from a measured zero. A `peak_` is a high-water mark. A `max_` can be a
configured cap or the largest observed value, depending on the field.

| Field | Meaning |
|---|---|
| `report_version` | Schema version, currently 1. |
| `build.tool`, `build.version`, `build.revision` | Tool (`swath`), stamped release or module version (`devel` if unavailable), and VCS revision when known (`-dirty` for a modified checkout). |
| `attempt.id`, `attempt.started_at` | Random 128-bit hex ID and start of this invocation. Match the ID in the error file, progress sample and log. |
| `run.id` | Shared across a journaled run and its resumes and used in remote part names `data/RUN/ATTEMPT/`. An unjournaled run uses its attempt ID. Absent before the output opens. |
| `args_hash` | SHA-256 of the frozen tool, format, schema, key cap, writer, part size, row bound, provider, source identity (including route, region and prefix) and filters, plus bucket destination identity and layout when applicable. Excludes credentials. |
| `invocation.argv` | Canonical arguments, with each option spelled `--name=value`. Swath substitutes `[redacted]` for secret values and URL user info, query and fragment in source, destination and endpoints. Other values, including filter rules, retain their spelling. |
| `invocation.source`, `invocation.narrowing`, `invocation.narrowed_prefixes` | Effective source root, the result of include-prefix narrowing, and the disjoint prefixes listed separately when the shared-prefix probe returned `access_denied` (`narrowing` is `narrowed_prefixes`). See [filter rules](filter-rules.md#what-narrows-the-listing). |
| `invocation.out`, `invocation.resume`, `invocation.schema_id`, `invocation.metadata` | Output path, whether continuing a run, schema and metadata tier where applicable. |
| `invocation.workers`, `invocation.encoders`, `invocation.sort_buffer_bytes`, `invocation.part_size_bytes` | Worker and encoder counts, ordering budget and target part size. |

| Field in `invocation.prior` | Meaning |
|---|---|
| `path`, `source`, `counted`, `cuts` | Absent when the run listed `narrowed_prefixes`, which use no prior. Seed path, kind (`dataset` or `cuts`), whether counts are available and number of cuts offered. Zero cuts can mean a dataset whose page index will be read during listing. |
| `cuts_file`, `cuts_refused` | For a dataset prior, `read`, `absent` or `refused`, and the reason if refused. See [the cut file](cut-file.md#the-cut-file). |

## Outcome and clocks

| Field in `outcome` | Meaning |
|---|---|
| `status`, `error` | Publication status (`committed`, `written`, `listed`, `stopped`, `failed`) and human error message when present. |
| `class`, `exit_code`, `cause`, `resumable` | How the command ended, process code, underlying reason and whether it can continue. `ok` includes an early pipe close. See [exit codes and supervisor actions](exit-codes.md). |
| `complete`, `stop_reason`, `unreadable` | Complete means the listing reached the end of its filtered scope with zero unreadable entries. It records how the run ended, not a recount of the source ([coverage](../results.md#what-it-does-not-do)). Omitted entries contribute no rows or totals. Stop reasons include `end_of_scope`, diagnostic `max_keys` and `downstream_closed`. An attempt with no output has false completeness and no coverage stop reason. Unreadable count is absent before the source reports. |
| `stop_source`, `unrecorded` | Signal or limit that stopped the invocation (with `+forced_exit` after the shutdown grace), and why the outcome could not be recorded in `error.json`, if applicable. |

Source failures distinguish unusable credentials (`auth`), missing listing permission
(`access_denied`), and missing source bucket or container (`not_found`: S3 `NoSuchBucket`,
GCS listing 404 `notFound`, Azure `ContainerNotFound`). A missing prefix lists empty.
A missing output bucket is a destination failure. For `region_redirect` the S3 message
names the expected region. Other labels include `throttle`, `timeout`, `parse` and
`unsupported`. If nothing answered and connections were refused, unroutable or unresolved
for 30 seconds, the outcome is `stuck`, exit 75, cause `unreachable`, with the endpoint
in the message. Retry and requeue follow the failure's transient classification,
but a listing page that spends its retries five times on answers that do not parse ends the run (`parse`).
Other service errors retain the status and provider code or reason in the message.
Invalid pages are protocol violations. Caller cancellation keeps its own stop outcome.

| Field in `timings` | Meaning |
|---|---|
| `started_at`, `finished_at`, `wall_ms` | Run start after parsing, end and elapsed milliseconds between them. |
| `session_ms` | Whole invocation since `attempt.started_at`, including credential lookup, retained-part verification on resume and publication. |
| `listing_ms`, `listing_finished_at` | From run start through setup, provider listing and ordered handoff of the final row. |
| `provider_finished_at` | All provider ranges listed, none in flight. Absent if listing never finished. The ordering tail can continue until `listing_finished_at`. |
| `drain_ms`, `publication_ms` | From ordered handoff until the encoders close the last part, then until manifest installation. Each appears once its phase completes. |
| `user_cpu_ms`, `sys_cpu_ms` | Process user and system CPU milliseconds, when measured. |

| Field in `process` | Meaning |
|---|---|
| `peak_rss_bytes` | Peak resident set (Linux VmHWM, macOS getrusage, Windows peak working set). Absent along with CPU times where resource usage is unavailable. |

## Output

On a successful fresh run, fetched minus filtered equals emitted. On a successful resume,
add `diagnostics.resources.spill.durable.resume.replayed_rows` to that difference.
A stopped run may already have fetched rows it never handed on. A successful new commit
contains retained plus emitted rows. A resume that finds a prior commit reads its counts
from the manifest without emitting or retaining any rows in this invocation.

| Field in `output` | Meaning |
|---|---|
| `rows_fetched`, `rows_filtered`, `rows_emitted` | Rows this attempt listed, dropped by filters and handed on in order (counted, in no order, for totals, diagnostic counts and `--no-sort` text). |
| `empty_prefixes` | Those of `invocation.narrowed_prefixes` under which a completed run found no key. A resume leaves out the ones earlier attempts finished. |
| `rows_retained`, `rows_durable`, `rows_committed` | Rows kept from earlier attempts, rows in journaled or committed parts, and rows in the committed dataset. |
| `parts_written`, `parts_retained`, `output_bytes` | Newly written and retained parts, and the dataset's part bytes. |
| `replaced` | True if `--overwrite` installed a new dataset in place of the old, which remained readable until commit. Absent otherwise. |
| `object_bytes` | Sizes accepted this attempt after filtering, each name once, excluding directory lengths. Includes unemitted fetched rows on a stop and excludes replayed spill. Absent for unknown sizes. Hard links count per name here. |
| `committed_object_bytes` | Manifest sum for all committed rows, including retained parts and replayed rows exactly once. Absent before commit, for unknown sizes or older retained parts without size accounting. Zero is a known total. |
| `versions`, `distinct_keys`, `live_objects` | Versions excluding S3 delete markers, surviving distinct keys and surviving live versions. Present even when zero for versions schemas. Counts cover filtered rows at ordered handoff (validated rows for totals and counts), excluding earlier attempts, pending batches, held tails, relisting and raw overfetch. |
| `delete_markers`, `noncurrent` | On S3, versions plus delete markers equals emitted rows when the run completes. Live objects are latest nonmarkers. On GCS and Azure, versions equals live plus noncurrent. A live GCS generation is latest with null deletion time. Noncurrent Azure rows include older versions, snapshots and soft-deleted blobs. |

| Field in `output.text` | Meaning |
|---|---|
| `format`, `destination`, `compression` | Text format, file path or `-` for stdout, and compression. |
| `rows`, `bytes` | Rows counted as each batch is written into the output's buffer, before it is flushed, and bytes delivered after compression. `rows` is not a delivered count: it can include rows a stream's reader never received, and leave out rows a failed batch had already delivered. An incomplete file is discarded. A stream can already have delivered rows: read `complete` and `stop_reason`. |

| Field in `output.totals` | Meaning |
|---|---|
| `depth`, `prefixes`, `max_prefixes` | Summary depth, printed rows including the total, and prefix cap. |
| `primary`, `primary_reason` | Size-sort column (`size` or `allocated_bytes`) and why. Reasons are `flag` for an explicit measure, `default` for a local listing with allocation, `object_store`, `names_tier`, `platform` for a host without block counts, or `dataset` when saved files lack allocation. |
| `objects`, `dirs`, `not_objects` | Objects (local files), directories and rows that count as no object (directories and delete markers). |
| `size`, `size_missing` | Known apparent file bytes and number of objects missing a size. A total without a known size can be null. Read byte totals as 64-bit integers, even above 2^53. |
| `allocated_bytes`, `allocated_bytes_missing` | Known allocated bytes for files and directories, and entries missing allocation. Null if no entry supplied blocks or the source has no allocation measure. |
| `max_last_modified` | Latest object modification time, null if no object supplied one. |
| `links_once`, `linked_rows`, `inodes`, `max_inodes` | Whether identified hard links count once, rows with multiple links, distinct such inodes and their cap. `--count-links` counts each name. Names-only listings and Windows stat-tier rows lack link identity. See [size summary rows](du-rows.md#du-rows). |

| Field in `output.remote` | Meaning |
|---|---|
| `destination`, `work_dir` | Bucket destination URI (with ` at ` and endpoint when set) and local work directory. |
| `commit` | `created` on successful creation. `confirmed` if a lost or refused answer was resolved by reading the candidate back. `resumed` if an earlier commit was found and cleanup finished. `lost_race` if another manifest won. `unresolved` if neither outcome could be established (everything is kept). Absent before commit is attempted. |
| `manifest`, `manifest_identity`, `manifest_sha256` | Committed manifest URI, provider identity (GCS generation, S3 version ID or ETag, Azure ETag) and SHA-256. |
| `uploads`, `uploads_aborted`, `aborts_unconfirmed` | Completed and aborted uploads. Unconfirmed S3 multipart aborts can leave parts until lifecycle cleanup. Count absent when zero and for GCS and Azure, whose aborts send nothing to confirm. |
| `upload_bytes`, `upload_wait_ns` | Bytes handed to uploads and total encoder time in writes and completions, including waiting for the preceding chunk, part or block. |
| `retries`, `retry_classes` | SDK retries by `http_STATUS`, `timeout`, `connection` or `other`. |
| `objects_verified` | Retained parts read in full and checked on resume. |
| `orphans_deleted`, `orphans_gone`, `orphans_left`, `orphans_unproven` | Unreferenced objects deleted by recorded generation, already absent or replaced, left after failed deletion, or allocated names without proven creation (untouched). |

## Requests and cost

These groups are absent before opening a source with request accounting and for local listings.
Read the provider latency distribution and in-flight time under `diagnostics.source.stats.counters.values`
(`inflight.p50_ns`, `inflight.p90_ns`, `inflight.p99_ns`, `inflight.busy_ns`).

| Field | Meaning |
|---|---|
| `requests.http_attempts` | All counted source HTTP attempts, including pages, probes, retries and engine requeues. |
| `requests.retries`, `requests.throttles`, `requests.timeouts` | Retry-loop repetitions, throttle failures and timeout failures. Credential waits before an HTTP attempt can increase retries and timeouts at zero HTTP attempts. |
| `requests.failure_warnings`, `requests.log_dropped` | Persistent-failure warnings and log records dropped when stderr did not drain. |
| `cost.cost_usd`, `cost.basis.rate_per_1k_usd`, `cost.basis.source` | Estimated USD equals attempts times the rate per 1,000 divided by 1,000. The built-in rate is 0.005 for `aws-list-reference-rate` and `gcs-class-a-reference-rate` on AWS S3's default route and GCS's canonical JSON API route (including an explicit equivalent GCS endpoint). Custom endpoints without a tariff, Azure and Vercel have null cost and basis. |

<!-- report:end -->

## Example

For a local directory containing one four-byte file and one empty directory, write the listing
to a fresh sibling directory and the attempt's report to a fresh file. Check coverage before
using the committed count. The directory contributes a row and no apparent file bytes.

<!-- example: project -->
```bash
swath list media -q -o media-inventory --report attempt-1.json
jq -c '[.outcome.class,.outcome.complete,.output.rows_committed,.output.committed_object_bytes]' attempt-1.json
```

<!-- example: result -->
```json
["ok",true,2,4]
```

<a id="progress-file"></a>

For current-invocation samples during a listing, use the [progress file](progress.md).

<a id="diagnostics"></a>

For resource limits, provider counters, profiles and sampled history, see [Run diagnostics](report-diagnostics.md#diagnostics).
