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
`list.report.json` are unpublished. [NOAA run record](../internals/measurements.md#a-public-bucket-for-the-home-page-noaa-gestofs-pds-2026-11-15) · [Trace from the field guide](https://swath.varve.io/runs/noaa-gestofs-pds/){target="_self"}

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

The sizing guide also uses three measurements from fixtures. With a fake at 50 ms on
2026-11-07, the median share of rows ahead of the output at peak over 64 lists of 20M keys
or more was 71 % at 64 workers and [94 % at 256 workers](../internals/measurements.md#workers-one-core-and-the-study-harness-through-the-fake).
The 53.2 bytes per row came from delta+zstd spill
frames with `idc-open-data` keys and a synthetic payload with random MD5 ETags.
[Sorted runs on the fake](../internals/measurements.md#engine-campaign-2026-11-07-prod-key-lists-through-a-fake-at-50-ms) · [Spill frame benchmark](../internals/measurements.md#delta-coded-spill-frames)

The sizing guide's sample, recorded in the repository on 2026-11-17, gives
64,380,928 bytes peak RSS, 23.62966488956588 output bytes per row and zero peak spill for 5,252 objects under
`s3://noaa-gestofs-pds/stofs_2d_glo.20230113/`. The transcript omits the run date and build.
[Original sample](https://github.com/varveio/swath/blob/ea5c99b22b1ca93e945df14db848925749fc2008/docs/size-a-run.md#measure-a-prefix-of-your-own) · [Measure a prefix of your own](../size-a-run.md#measure-a-prefix-of-your-own)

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
