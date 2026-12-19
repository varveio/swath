# Tune a listing

Choose an adjustment from a completed run's report or two progress samples from the same attempt. Compare the same source scope and output mode on the same machine. Record which setting changed.

## Before you begin

Start at the provider's default. S3, GCS and flat Azure normally use 64 workers. Vercel Blob defaults to four. A local walk defaults to four per CPU, capped at 64. Keep the default on a small runner until you have its peak memory and output rate. The one-core sorted runs were CPU- and disk-bound. Peak memory on a one-vCPU, 1–2 GB host has not been established by the larger-machine runs. [Compare measured runs](../measurements/listing-runs.md) and [worker trials](../internals/measurements.md#workers-one-core-and-the-study-harness-through-the-fake)

<a id="workers"></a><a id="throttling"></a>

## 1. Check whether listing or writing sets the pace

Inspect `requests.throttles`, `timings.wall_ms` and `process.peak_rss_bytes` in the report. While listing, compare `inflight` and `limit` in successive progress samples. A 429 or S3 503 SlowDown costs retries and time. On S3, GCS and Azure the adaptive limit falls under sustained throttling and rises again with usable answers. A few throttles with the limit near the worker count need no intervention.

Cap `--request-rate` below your share of a shared quota. Lower `--workers` if the store consistently throttles there. When the limit stays at one or two for minutes, try `--no-adaptive-limit` with a fixed request rate. Key-space probes can then run alongside the workers, taking in-flight requests above the worker count. After ten seconds of repeated failures without any usable answer, look for the [request warning](troubleshoot-a-run.md#a-warning-repeats-about-failing-requests).

[See how throttling changed the worker limit on a test server](../measurements/local-runs.md#workers-and-spill).

Try more workers only when the service, CPU and memory have headroom. For a 64-worker range listing, 256 is a useful comparison. On a network filesystem, extra workers can hide latency. A busy disk, encoder or single ordered text stream may absorb none of the extra listing throughput. Use separate directories and fresh reports. Both runs below walk the same readable directory and write complete datasets.

<!-- example: compare -->
```sh
swath list media -o baseline --report baseline.json --no-stats
swath list media -o trial --workers 2 --report trial.json --no-stats
jq -c '{workers:.invocation.workers,rows:.output.rows_committed,complete:.outcome.complete}' trial.json
```

<!-- example: changed -->
```json
{"workers":2,"rows":5,"complete":true}
```

[Compare worker counts on the measured hosts](../measurements/local-runs.md#workers-and-spill).

<a id="short-of-memory-or-disk"></a><a id="three-flags-on-a-small-runner"></a><a id="memory"></a>

## 2. Fit the sort and encoders to memory

The default sort buffer uses 1/16 of detected memory, up to 1 GiB (128 MiB when detection fails). Detection takes the least of physical memory, the container limit and `GOMEMLIMIT`. At 2, 4, 8 and 16 GiB the defaults are 128, 256, 512 and 1,024 MiB. A buffer below 128 KiB is refused (exit 2). Read the chosen basis in `diagnostics.sort_buffer`.

When `diagnostics.resources.spill.rows` approaches rows listed and memory is free, try a larger buffer. If RSS approaches available memory, lower workers, encoders and sort buffer together. Shrinking the buffer alone can just increase spill. Count in-flight pages, compression, Parquet writers and Go runtime overhead. The last parts can take about another sort buffer after listing. Go's memory limit is soft. An OS or cgroup kill can leave no fresh outcome.

A local sorted listing reads an entire directory to sort its names. A Linux count can read a large directory in batches. macOS and Windows counts read it whole. Prefix totals also need memory per distinct prefix, capped by `--max-prefixes`. On Azure a counted seed can raise the default page from 1,000 to 5,000 entries, about five times the memory per in-flight page.

<a id="encoders"></a><a id="part-size"></a>

## 3. Adjust writers and part boundaries

Parquet encoder admission starts from available CPUs (`GOMAXPROCS`), file descriptors and a separate memory allowance of 1/16, capped at 1 GiB. More writers can start after listing. Each writer to a bucket also needs an upload buffer (default 8 MiB). An explicit `--encoders` stays fixed. Swath warns when the host cannot carry it. Lower it to share CPU or memory. For zstd text it controls compression jobs (a few MiB each). Gzip uses one stream. [Encoder sizing](../internals/run-lifecycle.md#encoder-sizing)

The default part-size target is 64 MiB with no row cap. Smaller parts suit readers that load a whole part. Larger parts reduce file count. `--part-max-rows` also cuts by rows. At 100,000 parts, 64 MiB per part and about 30 bytes per row, the order of magnitude is 200 billion objects. The default 30-second time cut, larger rows or smaller parts can reach the limit much sooner. Exit 1 with cause `part_limit` calls for a fresh listing with larger parts. A version group stays together across all three thresholds.

<a id="disk"></a><a id="three-bad-patterns"></a>

## 4. Relieve spill pressure

Use disk-backed space for spill. On tmpfs its pages consume memory outside peak RSS. The warning names the directory and advises writing the output to a disk.

<!-- example: tmpfs -->
```text
swath: warning: rows are spilling to inv/.swath/spill, which is on tmpfs: they are held in memory (outside the peak RSS); write the output to a disk
```

Under pressure, `order.spill_pressure_since` appears. After two minutes Swath reports that listing is waiting on the writer, then repeats every 30 minutes while the wait continues.

With the default cap, free space or grow the filesystem online. The cap follows it. With an explicit cap, stop the run and resume with a larger `--spill-budget` on a disk with that much room. For a journaled listing, replace `DIR` with its output or work directory.

<!-- spill-resume:begin -->
```sh
swath resume DIR --spill-budget 200GiB
```
<!-- spill-resume:end -->

To check the override after the resume finishes, read the cap and its source from the report.

<!-- spill-cap:begin -->
```console
$ jq -c '.diagnostics.resources.spill | {max_by,max_bytes}' DIR/run.json
{"max_by":"spill_budget","max_bytes":214748364800}
```
<!-- spill-cap:end -->

A plain resume keeps the fixed cap. Left alone the run can finish at output speed, which can take hours or days. Bound an unattended wait with `--spill-wait-timeout` (exit 74). A full disk or quota writing a part, journal or manifest also exits 74. A read-only filesystem or denied write can instead fail with exit 1. [Size the work disk](../size-a-run.md#disk-sizing)

[Compare the recorded spill wait with its timeout](../measurements/local-runs.md#workers-and-spill).

## Check it worked

Here the trial actually used two workers and committed the same five rows. Compare wall time and peak RSS across both reports. Check request count, throttles and peak spill for the resource you changed. If listing ends sooner but draining takes longer, the extra workers have not necessarily shortened the job. Compare the 1,024- and 2,048-worker sorted runs and the separate count on the same 32-vCPU host. [Swath 0.4.0 runs, 2026-11-17](../internals/measurements.md#a-billion-live-objects-on-the-040-release-against-032-sentinel-cogs-2026-11-17)

## Next

[Read a run report](../reference/report-diagnostics.md) for a constrained phase or [seed a repeat](repeat-a-listing.md) to reduce spill when the source distribution is known.
