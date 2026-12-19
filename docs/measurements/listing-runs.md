# Measured listing runs

How long does Swath take to write a sorted inventory of a large S3 bucket, and how much memory and disk does it
use? Each figure comes from one run: an observation on that machine and that day, not a rate.

<a id="what-a-bucket-needs"></a>

## Whole public buckets

On 2026-12-18 the S3 Listing Study, which Varve maintains, completed five anonymous listings with Swath 0.6.0 at
2,048 workers. Each ran on one 64-vCPU VM in GCP us-east1, wrote sorted Parquet to a local disk, exited
successfully and committed a complete dataset. Counts are the objects observed during each listing.
[Command, machine, run reports and every field](../internals/measurements.md#whole-public-buckets-on-the-060-release-2026-12-18) · [The study's record](https://github.com/varveio/s3-listing-study/blob/main/receipts/swath-live-scale-20261218/RECORD.md)

| Bucket (region) | Objects | Elapsed | Peak RSS | Spill peak | Disk peak | Dataset |
|---|---:|---:|---:|---:|---:|---:|
| janelia-cosem-datasets (us-east-1) | 703,936,946 | 118.0 s | 5.6 GiB | 12.3 GB | 24.4 GB | 12.3 GB |
| sentinel-cogs (us-west-2) | 1,099,953,764 | 207.1 s | 6.3 GiB | 32.8 GB | 65.6 GB | 32.9 GB |
| its-live-data (us-west-2) | 1,952,292,277 | 370.2 s | 7.4 GiB | 36.7 GB | 75.9 GB | 38.9 GB |
| usgs-lidar-public (us-west-2) | 1,985,569,312 | 329.0 s | 6.0 GiB | 43.9 GB | 88.9 GB | 45.1 GB |
| elevation-tiles-prod (us-east-1) | 10,293,380,300 | 1,537.4 s | 8.5 GiB | 187.4 GB | 412.1 GB | 224.5 GB |

Elapsed runs from process start to exit. Peak RSS is resident memory. Spill is temporary disk space for rows waiting
to be written. Disk peak is the largest drop in free space, spill and parts together. GB are 10^9 bytes.

## Sizing a large run

- **Memory.** Peak RSS was 5.6 to 7.4 GiB from 0.70 to 1.99 billion objects, not in order of size, and 8.5 GiB at
  10.29 billion. [Fit memory](../guide/tune-a-run.md#memory)
- **Disk.** All five used 35 to 60 GB per billion objects at peak, spill and output together: 412 GB at 10.29
  billion. For a first local listing, allow output plus twice peak spill plus the reserve. [Size the disk](../size-a-run.md#disk-sizing)
- **Time.** Objects divided by elapsed time came to 5.3 to 6.7 million a second, the highest at 10.29 billion.
- **Throttling.** S3 throttled two runs a few thousand times each. Swath retried, and all five completed.
  [Throttling](../guide/tune-a-run.md#throttling)

## What these runs do not show

These runs measured local sorted Parquet only, one run per bucket on one machine size. Text output matters: on
2026-11-17 Swath 0.4.0 listed sentinel-cogs (1.09 billion objects) in 621 s for zstd TSV and 238 s for sorted
Parquet on the same VM, and the TSV run spent 477 s writing one ordered stream after listing ended
([#633](https://github.com/varveio/swath/issues/633), open). The study's
smaller 0.6.0 TSV runs on replayed buckets are [in the internal record](../internals/measurements.md#the-studys-replay-runs-of-060-december-2026).
For your own bucket, measure peak RSS and bytes per row on a representative prefix with the intended disk and output.

<a id="noaa-2026-11-15"></a><a id="spill-across-production-runs"></a><a id="noaa-prefix-and-interrupted-runs"></a><a id="sentinel-cogs-2026-11-17"></a>

Earlier measurements: Swath 0.4.0 on sentinel-cogs, 2026-11-17, on [32](../internals/measurements.md#a-billion-live-objects-on-the-040-release-against-032-sentinel-cogs-2026-11-17) and [64 vCPUs](../internals/measurements.md#the-same-bucket-on-64-vcpus-at-2048-workers-sentinel-cogs-2026-11-17) · [production listings, 2026-11-13](../internals/measurements.md#spill-at-billion-scale-and-a-spill-cap-too-small-2026-11-13) · [NOAA, 2026-11-15](../internals/measurements.md#a-public-bucket-for-the-home-page-noaa-gestofs-pds-2026-11-15) · [NOAA prefix runs](noaa-prefix.md)

## Cost

These runs sent 1.01 to 1.07 HTTP attempts per 1,000 objects. The reports estimate request cost at a reference rate;
they hold no billed totals and no tariff for us-west-2. For a budget, use your region's price.
[How the report estimates cost](../reference/run-report.md#requests-and-cost)
