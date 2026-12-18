# Measured listing runs

How long does Swath take to write a sorted inventory of a large S3 bucket, and how much memory and disk
does it need? Each figure below comes from one run: an observation on that machine and that day, not a rate.

<a id="what-a-bucket-needs"></a><a id="sentinel-cogs-2026-11-17"></a>

## Whole public buckets

On 2026-12-18 the S3 Listing Study, which Varve maintains, ran Swath 0.6.0 once on each of five public S3
buckets, anonymously, one after another. Each run had one Spot n4-highcpu-64 VM (64 vCPUs, 125 GiB) in GCP
us-east1 and wrote a sorted Parquet dataset to its 1,500 GB Hyperdisk Balanced disk. One run is pending.

<!-- example: live-2026-12-18 -->
```sh
swath list --output=OUT --s3-region=REGION --anonymous --workers=2048 --report=OUT.json --no-progress \
  --color=never s3://BUCKET
```

| Bucket (region) | Objects | Elapsed | Peak RSS | HTTP attempts | Throttles | Spill peak | Disk peak | Dataset |
|---|---:|---:|---:|---:|---:|---:|---:|---:|
| janelia-cosem-datasets (us-east-1) | 703,936,946 | 118.0 s | 5.6 GiB | 724,380 | 3,953 | 12.3 GB | 24.4 GB | 189 parts, 12.3 GB |
| sentinel-cogs (us-west-2) | 1,099,953,764 | 207.1 s | 6.3 GiB | 1,138,223 | 0 | 32.8 GB | 65.6 GB | 494 parts, 32.9 GB |
| its-live-data (us-west-2) | 1,952,292,277 | 370.2 s | 7.4 GiB | 2,090,210 | 3,272 | 36.7 GB | 75.9 GB | 995 parts, 38.9 GB |
| usgs-lidar-public (us-west-2) | 1,985,569,312 | 329.0 s | 6.0 GiB | 2,019,027 | 0 | 43.9 GB | 88.9 GB | 668 parts, 45.1 GB |
| elevation-tiles-prod | pending | | | | | | | |

Elapsed time runs from process start to exit. GB are 10^9 bytes. Disk peak is the largest drop in free
space during the run, spill and parts together. Every run exited 0 with a complete dataset. Listing ended
after 80 to 256 s; writing the rows still waiting took 36 to 106 s more, and publication 2 to 10 s.
[Every field and the run reports](../internals/measurements.md#whole-public-buckets-on-the-060-release-2026-12-18)

## Replay copies of real buckets

In December 2026 the same study ran Swath 0.6.0 at 64 workers, writing a TSV file, against copies of five
real buckets that its replay server served.

| Bucket copy | Keys | vCPUs | Elapsed | Peak memory |
|---|---:|---:|---:|---:|
| noaa-nws-fourcastnetgfs-pds | 4.08 million | 2 | 10 s ¹ | 1.1 GiB |
| nara-1950-census | 13.5 million | 8 | 27 s ¹, median of four | 2.1 to 2.2 GiB |
| real-changesets, no `/` in any key | 13.9 million | 2 | 36 s ¹ | 1.2 GiB |
| noaa-nbm-grib2-pds | 66.4 million | 8 | 100 s | 2.1 GiB |
| aws-public-blockchain | 143 million | 8 | 249 s (244 to 264, three runs) | 2.1 GiB |

¹ Too short for the replay server to grade its own timing. The replay server answers every request of one
kind after the same fixed delay, with no slow tail and no throttling: it is not S3. Most figures are single
runs, the study does not rank tools, and it discloses that Swath 0.6.0 carries a constant tuned on
noaa-nws-fourcastnetgfs-pds. [The study's summary](https://github.com/varveio/s3-listing-study/blob/main/RESULTS.md#how-fast-was-each-tool) · [Detail](https://github.com/varveio/s3-listing-study/blob/main/docs/results-2026-12.md)

## Sizing a large run

- **Memory.** Peak RSS stayed between 5.6 and 7.4 GiB from 0.70 to 1.99 billion objects, not in order of
  size, with the 1 GiB sort buffer and 32 to 64 encoders Swath chose. [Fit memory](../guide/tune-a-run.md#memory)
- **Disk.** 92 to 99.8 % of the rows were waiting for the writer at the peak. Spill and the dataset each
  took 17.5 to 30 bytes per object: 35 to 60 GB of disk per billion objects. [Size the disk](../size-a-run.md#disk-sizing)
- **Throttling.** S3 throttled two runs a few thousand times each, and Swath retried. The request limit fell
  once, to 1,434 of 2,048, near the end of its-live-data. [Throttling](../guide/tune-a-run.md#throttling)

Measure peak RSS and bytes per row on a representative prefix with your intended disk and output mode.

## What these runs do not show

Each bucket ran once, on one machine size and worker count, writing sorted Parquet to a local disk. Counts,
writes to a bucket, other machines and text output at this size have no 0.6.0 runs. Text was slower in the
last measurement: on 2026-11-17 Swath 0.4.0 wrote sentinel-cogs as zstd TSV in 621 s, as sorted Parquet in
238 s ([#633](https://github.com/varveio/swath/issues/633), open). Each object count is the bucket's at that hour.

<a id="noaa-2026-11-15"></a><a id="spill-across-production-runs"></a><a id="noaa-prefix-and-interrupted-runs"></a>

## Earlier measurements

Swath 0.4.0 and pre-release runs stay in the internal record, by build and date: sentinel-cogs on
[32](../internals/measurements.md#a-billion-live-objects-on-the-040-release-against-032-sentinel-cogs-2026-11-17)
and [64 vCPUs](../internals/measurements.md#the-same-bucket-on-64-vcpus-at-2048-workers-sentinel-cogs-2026-11-17) (2026-11-17),
[35 production listings](../internals/measurements.md#spill-at-billion-scale-and-a-spill-cap-too-small-2026-11-13) (2026-11-13)
and [the field guide's NOAA run](../internals/measurements.md#a-public-bucket-for-the-home-page-noaa-gestofs-pds-2026-11-15) (2026-11-15).
The guides' small examples come from [NOAA prefix runs](noaa-prefix.md).

## Cost

A range listing sends about one request per page (up to 1,000 keys on S3 and GCS, 5,000 on Azure Blob),
plus seed, split-probe and retry requests. The 0.6.0 runs above sent 1.02 to 1.07 HTTP attempts per 1,000
objects. The run report's `cost.cost_usd` prices AWS S3 and GCS's own endpoint at 0.005 USD per 1,000
attempts, an undated rate equal to the repository's 2026-10-21 S3 Standard us-east-1 LIST price. A resume
can cost more because it lists unpublished rows again, except those it replays from retained spill. For a
budget, use the price for your region and request class. [Dated S3 tariff](../../scripts/provider-conformance/s3_live.py) · [Run report](../reference/run-report.md#run-report)
