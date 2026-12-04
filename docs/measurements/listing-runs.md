# Measured listing runs

How much time, memory and disk did Swath use to count a public S3 bucket or write its
sorted inventory? Wall time includes the work after the last listing page. Peak RSS
measures resident memory. Spill is temporary disk space for rows waiting to be written.

## What a bucket needs

### NOAA, 2026-11-15

Swath listed `s3://noaa-gestofs-pds/` in AWS us-east-1 anonymously from a shared
4-vCPU cloud VM with 7.7 GiB of RAM and an ext4 disk. The client region was not recorded.
Build `d8fbe439` used its defaults of 64 workers and seeding. Each run covered the
whole bucket, one after the other.

<!-- example: noaa -->
```sh
swath diag list s3://noaa-gestofs-pds/ -o noaa --anonymous --s3-region us-east-1 \
  --trace noaa-gestofs-pds.trace.jsonl --report list.report.json --stats --no-progress --color never \
  --max-duration 30m
```

| Run (start UTC) | Objects | Requests | Wall | Peak RSS | Output |
|---|---:|---:|---:|---:|---|
| Sorted Parquet (12:22:05) | 37,064,981 | 39,016 | 60.9 s | 1.51 GiB | 11 parts, 865,491,977 B (825 MiB) |
| Size totals, depth one, sorted by size (12:01:18) | 37,064,981 | 39,191 | 53.0 s | 109 MiB | 2,169 top-level prefixes |

The table shows the home page's run, one of three sorted runs. The earlier run took 62.1 s
and the later one, on a loaded host, took 128.3 s. Each figure is an observation, not a rate.
The size totals came from `swath du -d 1 --sort size`.
Both runs in the table listed 1,548,830,863,147,448 bytes. In the home page's run,
requests in flight averaged 52.3 of 64 and spill peaked at 618 MB.
The last range ended at 53.1 s. Draining, publication and finalization continued for about
7.8 s. The published trace visualization identifies the build and command. The raw trace and
`list.report.json` are unpublished. [NOAA run record](../internals/measurements.md#a-public-bucket-for-the-home-page-noaa-gestofs-pds-2026-11-15) · [Trace from the field guide](https://varve.io/swath/runs/noaa-gestofs-pds/){target="_self"}

### Sentinel COGs, 2026-11-17

Swath 0.4.0 (`7e75c77f59c9cc31248e6d1326d9140cb8be5567`) listed `s3://sentinel-cogs`
in AWS us-west-2 anonymously. Each configuration ran once, in a fixed order on each VM, with a
40-minute cap. Output went to the VM's disk and was deleted after each run. Object counts
increased between runs, consistent with a growing bucket. GB are 10^9 bytes.

**32 vCPUs.** The n4-highcpu-32 in GCP us-east1 had 62 GiB of RAM and a 400 GB disk.
The non-Spot VM used an Intel Xeon Platinum 8581C. The Go and Java arms ran between 09:54 and 10:31 UTC in the 0.3.2 container. Wall time and peak RSS came from the process timer. Disk peak was sampled every 5 s
above the filesystem's usage before each run. [32-vCPU commands and measurements](../internals/measurements.md#a-billion-live-objects-on-the-040-release-against-032-sentinel-cogs-2026-11-17)

<!-- example: sentinel-32 -->
```sh
swath list s3://sentinel-cogs -o OUT --workers 1024 --report R.json --anonymous --s3-region us-west-2 \
  --max-duration 2400s --stats -v --progress-interval 30s
swath list s3://sentinel-cogs -o OUT --workers 2048 --report R.json --anonymous --s3-region us-west-2 \
  --max-duration 2400s --stats -v --progress-interval 30s
swath du s3://sentinel-cogs -d 0 --workers 1024 --report R.json --anonymous --s3-region us-west-2 \
  --max-duration 2400s --stats -v --progress-interval 30s
```

| Output | Workers | Objects | Requests | Wall | Peak RSS | Spill peak | Disk peak |
|---|---:|---:|---:|---:|---:|---:|---:|
| Sorted Parquet, 494 parts, 32.6 GB | 1,024 | 1,091,734,257 | 1,117,576 | 289 s | 5.8 GB | 32.3 GB | 64.6 GB |
| Sorted Parquet, 496 parts, 32.6 GB | 2,048 | 1,091,738,583 | 1,130,199 | 338 s | 7.3 GB | 32.5 GB | 64.4 GB |
| Count, depth zero | 1,024 | 1,091,741,237 | 1,118,054 | 188 s | 1.3 GB | – | – |

At 1,024 workers the last listing page came at 196 s, the tail took 87 s and publication
6 s. At 2,048 workers the last page came at 194 s, the tail took 136 s and publication
8 s. CPU averaged 22.8 of 32 cores at 1,024 workers and 21.1 at 2,048.
Mean active requests were 685 and 1,122 respectively (peak 2,035 at 2,048 workers), and 997 of 1,024 for the count. The record does not establish why the tail took longer. The datasets were never
compared with each other.

**64 vCPUs.** Later that day a GCP Batch job ran on an n4-highcpu-64 in us-east1-b with
125 GiB of RAM and a 1,500 GB hyperdisk-balanced disk. All three runs used 2,048 workers.
Wall time is the time from process start to exit. [64-vCPU commands and measurements](../internals/measurements.md#the-same-bucket-on-64-vcpus-at-2048-workers-sentinel-cogs-2026-11-17)

<!-- example: sentinel-64 -->
```sh
swath list s3://sentinel-cogs -o cogs.tsv.zst --workers 2048 --anonymous --s3-region us-west-2
swath list s3://sentinel-cogs -o ds           --workers 2048 --anonymous --s3-region us-west-2
swath du   s3://sentinel-cogs -d 0            --workers 2048 --anonymous --s3-region us-west-2
```

| Output | Objects | HTTP attempts | Wall | Peak RSS | Spill peak | Disk peak |
|---|---:|---:|---:|---:|---:|---:|
| zstd TSV, one file, 37.6 GB | 1,091,779,640 | 1,128,531 | 621 s | 7.6 GB | 32.5 GB | 37.6 GB |
| Sorted Parquet, 495 parts, 32.7 GB | 1,091,787,122 | 1,129,194 | 238 s | 7.0 GB | 32.5 GB | 65.2 GB |
| Count, depth zero | 1,091,789,417 | 1,132,168 | 169 s | 2.7 GB | – | – |

The TSV run's last listing page came at 143 s. One ordered drain of the spill into the file
took 477 s, 77 % of the run. Parquet's last page came at 157 s and its tail took 73 s on
32 segment workers. Requests in flight averaged 358 for TSV, 996 for Parquet and 1,532 for the count. [Text output drain (#633)](https://github.com/varveio/swath/issues/633)

The billion-object sorted run used about 30 bytes per row of spill; 23–30 bytes per object of Parquet covered the NOAA and Sentinel COGs runs at the default part size.

A count writes no dataset or spill to disk. A sorted run's memory depends on `--sort-buffer`,
`--workers` and the encoders. These timed runs give no measurements for other bucket sizes.
For your own bucket, measure peak RSS on a representative prefix. Sorted Parquet also
completed with `GOMAXPROCS=1` on the three largest iteration lists through the 50 ms fake.
[One-core runs](../internals/measurements.md#workers-one-core-and-the-study-harness-through-the-fake)

### Spill across production runs

On 2026-11-13 the production record covered 35 completed listings of public S3 buckets,
50.6 billion objects in all. Swath 0.4.0-rc.2 wrote sorted Parquet to GCS using default
destination credentials and spilled to the work directory's disk. At the peak 96 to 99 %
of the rows were ahead of the output. Spill peaked at 18 to 22 bytes per row, about the
size of the Parquet output. The record gives no common elapsed time, host configuration
or worker count for those completed listings. [Production spill measurements](../internals/measurements.md#spill-at-billion-scale-and-a-spill-cap-too-small-2026-11-13)

[Fixture measurements](local-runs.md#workers-and-spill) give the row fractions and spill sizes used in the sizing example.

## NOAA prefix and interrupted runs

The [manifest, bounds and version rows](../examples/testdata/evidence/listing-runs/noaa-manifest.md) record the anonymous us-east-1 day prefix, its digest and the related local and filtered examples. The [terminal tree](../examples/testdata/evidence/totals/noaa-tree.txt) shows 5,252 objects and 383 GiB at 100 columns by 24 lines. Its run date and build are unknown.

| Run | Conditions | Observation |
|---|---|---|
| [Sizing pilot](../examples/testdata/evidence/large-runs/sizing-pilot.txt) | Anonymous day prefix, us-east-1, archived 2026-11-17. Host, build and run date unknown. | 5,252 objects, 383 GiB, one 121 KiB part in 1.0 s. Peak RSS 64,380,928 bytes, 23.62966488956588 output bytes per row, zero peak spill. |
| [Five-second deadline](../examples/testdata/evidence/large-runs/five-second-list.txt) | Anonymous whole bucket in us-east-1, 150-column terminal. | At three seconds: 2,026,002 objects, 69.2 TiB, 64 requests in flight and 2,095 calls. At the deadline: 3,603,746 listed, zero saved. |
| [Two-second sample](../examples/testdata/evidence/large-runs/two-second-sample.txt) | Separate terminal sample. | 1,441,002 objects, 51.6 TiB, zero parts. |
| [Completed prefix](../examples/testdata/evidence/large-runs/complete-prefix.txt) | Anonymous day prefix in us-east-1. | 5,252 rows, 32 HTTP attempts, zero throttles, peak RSS 63,320,064 bytes, 968 ms wall time (1.0 s displayed). |
| [Deadline and resume](../examples/testdata/evidence/large-runs/resume-prefix.txt) | 2026-11-17 12:04:05 UTC, two requests/s, one-second part interval, 11-second deadline. | Exit 124 with 2,033 rows in two parts. After lifting the deadline: 5,252 rows including the saved rows, four parts, 128 KiB, 383 GiB of objects. |

<details>
<summary>Recorded commands and terminal output</summary>

<!-- example: sizing-pilot -->
```sh
swath list s3://noaa-gestofs-pds/stofs_2d_glo.20230113/ -o sample --anonymous --s3-region us-east-1 \
  --report sample.json
jq '{peak_rss_bytes: .process.peak_rss_bytes,
     bytes_per_row: (.output.output_bytes / .output.rows_committed),
     spill_peak_bytes: .diagnostics.resources.spill.peak_bytes}' sample.json
```

<!-- example: five-second-list -->
```sh
swath list s3://noaa-gestofs-pds/ --anonymous --s3-region us-east-1 -o noaa-all --max-duration 5s
```

<!-- example: two-second-sample -->
```text
  listing · 1,441,002 objects · 51.6 TiB · 2.0s elapsed · 969,817 keys/s (avg 720,501) · 0 parts · 63 in flight · 1,510 API calls
```

<!-- example: complete-prefix -->
```text
  complete: 5,252 objects, 383 GiB in 1.0s → stofs (1 part, 121 KiB)
  next: swath show stofs · swath du --from-dataset stofs
```

<!-- example: resume-prefix -->
```text
  complete: 5,252 objects (2,033 from earlier attempts), 383 GiB in 4.0s · 795 keys/s → noaa (4 parts, 128 KiB)
  next: swath show noaa · swath du --from-dataset noaa
```

For the original 5,252-object NOAA prefix, the recorded seeded run used six counted cuts and seven requests versus 32 without a seed. See the commands, source, output, timings and report excerpt in the [recorded repeat listing](../examples/testdata/evidence/large-runs/seeded-repeat.txt).

<!-- example: seeded-repeat -->
```text
{
  "path": "noaa",
  "source": "dataset",
  "cuts": 6,
  "counted": true,
  "cuts_file": "read"
}
```

</details>

## Cost

An S3 or GCS page holds up to 1,000 keys, an Azure Blob page up to 5,000. A range listing
sends about one request per page plus delimiter listings for the seed, probes for split
points and retries. Seeding from a previous dataset (`--seed-from`) comes close to one request
per page. With a counted prior and the default page policy, Azure Blob asks for pages of 5,000.

The run report's `cost.cost_usd` applies 0.005 USD per 1,000 HTTP attempts on AWS S3
(`aws-list-reference-rate`) and GCS's own endpoint (`gcs-class-a-reference-rate`); the code
gives the rate no date. The repository's 2026-10-21 S3 Standard us-east-1 tariff records the same LIST price.
The run records give request counts without a billed total or a tariff for us-west-2. [Dated S3 tariff](../../scripts/provider-conformance/s3_live.py) · [Run report](../reference/run-report.md#run-report)

The progress line shows the estimate as `requests.http_attempts` grows. A resume can cost
more because it lists unpublished rows again, except those it replays from retained spill files.
Custom endpoints, Azure Blob and Vercel Blob have no request-cost estimate. For a budget,
use the price for your region and request class.
