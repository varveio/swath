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

| Run (start UTC) | Objects | Requests | Wall | Peak RSS | Output |
|---|---:|---:|---:|---:|---|
| Sorted Parquet (12:22:05) | 37,064,981 | 39,016 | 60.9 s | 1.51 GiB | 11 parts, 865,491,977 B (825 MiB) |
| Size totals, depth one, sorted by size (12:01:18) | 37,064,981 | 39,191 | 53.0 s | 109 MiB | 2,169 top-level prefixes |

Both runs listed 1,548,830,863,147,448 bytes. In the sorted run, spill peaked at 618 MB.
The last range ended at 53.1 s. Draining, publication and finalization continued for about
7.8 s. The published trace visualization identifies the build and command. The raw trace and
`list.report.json` are unpublished. [NOAA run record](../internals/measurements.md#a-public-bucket-for-the-home-page-noaa-gestofs-pds-2026-11-15) · [Trace from the field guide](https://swath.varve.io/runs/noaa-gestofs-pds/){target="_self"}

### Sentinel COGs, 2026-11-17

Swath 0.4.0 (`7e75c77f59c9cc31248e6d1326d9140cb8be5567`) listed `s3://sentinel-cogs`
in AWS us-west-2 anonymously. Each configuration ran once, in a fixed order on each VM, with a
40-minute cap. Output went to the VM's disk and was deleted after each run. Object counts
increased between runs, consistent with a growing bucket.

**32 vCPUs.** The n4-highcpu-32 in GCP us-east1 had 62 GiB of RAM and a 400 GB disk.
Wall time and peak RSS came from the process timer. Disk peak was sampled every 5 s
above the filesystem's usage before each run. [32-vCPU commands and measurements](../internals/measurements.md#a-billion-live-objects-on-the-040-release-against-032-sentinel-cogs-2026-11-17)

| Output | Workers | Objects | Requests | Wall | Peak RSS | Spill peak | Disk peak |
|---|---:|---:|---:|---:|---:|---:|---:|
| Sorted Parquet, 494 parts, 32.6 GB | 1,024 | 1,091,734,257 | 1,117,576 | 289 s | 5.8 GB | 32.3 GB | 64.6 GB |
| Sorted Parquet, 496 parts, 32.6 GB | 2,048 | 1,091,738,583 | 1,130,199 | 338 s | 7.3 GB | 32.5 GB | 64.4 GB |
| Count, depth zero | 1,024 | 1,091,741,237 | 1,118,054 | 188 s | 1.3 GB | – | – |

At 1,024 workers the last listing page came at 196 s, the tail took 87 s and publication
6 s. At 2,048 workers the last page came at 194 s, the tail took 136 s and publication
8 s. The record does not establish why the tail took longer. The datasets were never
compared with each other.

**64 vCPUs.** Later that day a GCP Batch job ran on an n4-highcpu-64 in us-east1-b with
125 GiB of RAM and a 1,500 GB hyperdisk-balanced disk. All three runs used 2,048 workers.
Wall time is the time from process start to exit. [64-vCPU commands and measurements](../internals/measurements.md#the-same-bucket-on-64-vcpus-at-2048-workers-sentinel-cogs-2026-11-17)

| Output | Objects | HTTP attempts | Wall | Peak RSS | Spill peak | Disk peak |
|---|---:|---:|---:|---:|---:|---:|
| zstd TSV, one file, 37.6 GB | 1,091,779,640 | 1,128,531 | 621 s | 7.6 GB | 32.5 GB | 37.6 GB |
| Sorted Parquet, 495 parts, 32.7 GB | 1,091,787,122 | 1,129,194 | 238 s | 7.0 GB | 32.5 GB | 65.2 GB |
| Count, depth zero | 1,091,789,417 | 1,132,168 | 169 s | 2.7 GB | – | – |

### Spill across production runs

On 2026-11-13 the production record covered 35 completed listings of public S3 buckets,
50.6 billion objects in all. Swath 0.4.0-rc.2 wrote sorted Parquet to GCS using default
destination credentials and spilled to the work directory's disk. At the peak 96 to 99 %
of the rows were ahead of the output. Spill peaked at 18 to 22 bytes per row, about the
size of the Parquet output. The record gives no common elapsed time, host configuration
or worker count for those completed listings. [Production spill measurements](../internals/measurements.md#spill-at-billion-scale-and-a-spill-cap-too-small-2026-11-13)

The sizing guide also uses two measurements from fixtures. With a fake at 50 ms and
64 workers, the median share of rows ahead of the output at peak was 71 % over 64 lists
of 20M keys or more on 2026-11-07. The 53.2 bytes per row came from delta+zstd spill
frames with `idc-open-data` keys and a synthetic payload with random MD5 ETags.
[Sorted runs on the fake](../internals/measurements.md#engine-campaign-2026-11-07-prod-key-lists-through-a-fake-at-50-ms) · [Spill frame benchmark](../internals/measurements.md#delta-coded-spill-frames)

The sizing guide's sample, recorded in the repository on 2026-11-17, gives
23.62966488956588 output bytes per row and zero peak spill for 5,252 objects under
`s3://noaa-gestofs-pds/stofs_2d_glo.20230113/`. The transcript omits the run date and build.
[Original sample](https://github.com/varveio/swath/blob/ea5c99b22b1ca93e945df14db848925749fc2008/docs/size-a-run.md#measure-a-prefix-of-your-own) · [Measure a prefix of your own](../size-a-run.md#measure-a-prefix-of-your-own)

## Cost

The tables count requests. For an estimate, the run report applies a reference rate to
`requests.http_attempts`, including probes and retries. The repository's 2026-10-21 tariff
for S3 Standard in us-east-1 records 0.005 USD per 1,000 PUT/COPY/POST/LIST requests.
The run records give request counts without a billed total or a tariff for us-west-2. [Dated S3 tariff](../../scripts/provider-conformance/s3_live.py) · [Run report](../reference/run-report.md#run-report)

Swath also estimates requests to GCS's own endpoint using a Class A reference rate.
Custom endpoints, Azure Blob and Vercel Blob have no request-cost estimate. For a budget,
use the price for your region and request class.
