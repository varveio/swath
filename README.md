# Swath

**Parallel listing and inventory for object stores and filesystems.**

[Install](#install-and-try) · [Save & query](#save-an-inventory-query-it-with-sql) · [Field guide](https://varve.io/swath/field-guide/) · [Docs](docs/README.md) · [Varve](https://github.com/varveio/varve)

[![CI](https://github.com/varveio/swath/actions/workflows/ci.yml/badge.svg)](https://github.com/varveio/swath/actions/workflows/ci.yml)
[![Latest release](https://img.shields.io/github/v/release/varveio/swath?label=release&color=143c44)](https://github.com/varveio/swath/releases)
[![Apache-2.0](https://img.shields.io/badge/license-Apache--2.0-143c44)](LICENSE)

![swath du s3://1000genomes: the largest prefixes of the bucket at any depth, each under its parent with its size, object count, share of the total as a bar, and newest object](docs/assets/readme-hero.png)

*477,714 objects (697 TiB) totaled in 3.5 s in one anonymous listing of `s3://1000genomes` (us-east-1) on a 4-vCPU cloud VM with 7.7 GiB RAM and no competing listing (build `a07cba64`, 2026-11-16; [command, terminal and timing](docs/internals/measurements.md#the-home-pages-lead-view-1000genomes-2026-11-16)).*

Find what takes up space in a bucket or directory, or save a sorted Parquet inventory to query offline. Swath reads listing metadata and leaves source contents untouched.

Swath is the listing engine behind [**Varve**](https://varve.io) ([GitHub](https://github.com/varveio/varve)), which adds offline `du`, monthly bucket prefix costs, descriptions and inheritable tag rollups, filename-pattern summaries, and a browser UI over saved inventories.

## Install and try

<!-- homebrew-install:begin -->
```sh
brew install varveio/tap/swath
```
<!-- homebrew-install:end -->

Or [install Swath](docs/install.md) from a release archive for
[Linux](docs/install.md#linux), [macOS](docs/install.md#macos) or [Windows](docs/install.md#windows),
[run the container image](docs/guide/run-the-container.md), or [build a particular revision](docs/guide/build-from-source.md).
Swath is pre-1.0. Flags and schemas can change between releases.

In an empty directory, make a file and list its name.

<!-- example: local -->
```console
$ mkdir media && printf 'cut\n' > media/notes.txt && swath list --columns key media
key
notes.txt
```

Bucket listings send billable requests, charged to the owner or the requester on requester-pays buckets. To try the hero’s public bucket, `--anonymous` sends no credentials and `--s3-region` names the bucket’s region. [Choose a source and credentials](docs/sources/README.md).

<!-- example: hero -->
```bash
swath du s3://1000genomes --anonymous --s3-region us-east-1
```

With Docker, `-t` gives Swath a terminal to draw the view on.

<!-- docker-hero:begin -->
```bash
docker run --rm -t ghcr.io/varveio/swath:latest du s3://1000genomes --anonymous --s3-region us-east-1
```
<!-- docker-hero:end -->

## Save an inventory, query it with SQL

From beside `media`, save its listing to a fresh directory. Anyone who can read the inventory can see its names. The manifest commits sorted Parquet parts in the [SeekParquet format](https://github.com/varveio/seekparquet). Check coverage before using the rows, which reflect observations over the listing interval. [Your first inventory](docs/first-inventory.md).

<!-- example: save -->
```bash
swath list media -q -o media-inventory
swath show media-inventory | awk 'NR == 1 || $1 == "coverage"'
```

<!-- example: verdict -->
```text
media-inventory: complete
  coverage  nothing unreadable; no filters; no exclusions
```

All parts here belong to the fresh local manifest. Group these UTF-8 file names by extension in DuckDB.

<!-- example: sql -->
```sh
duckdb -csv -c "SELECT regexp_extract(decode(key), '\.(\w+)$', 1) AS ext,
       count(*) AS files, sum(size) AS bytes
  FROM 'media-inventory/data/*.parquet' WHERE kind = 'file'
  GROUP BY ext ORDER BY bytes DESC, ext"
```

<!-- example: groups -->
```text
ext,files,bytes
txt,1,4
```

[Query a listing](docs/query.md) with DuckDB, pandas or Spark, [total saved rows](docs/guide/total-a-listing.md#totals-from-a-saved-dataset) or [import them into Varve](docs/guide/use-with-varve.md). After a refresh, [read the selected snapshot](docs/format/manifest.md), which can select slices of parts. [5,252-object NOAA prefix example](docs/first-inventory.md#noaa-prefix-example).

On 2026-12-18, Swath 0.6.0 listed 1,099,953,764 objects from `sentinel-cogs` and wrote a sorted Parquet inventory in 207 seconds. The anonymous run used 2,048 workers on one 64-vCPU VM in GCP us-east1. [Measured runs and conditions](docs/measurements/listing-runs.md).

## Go further

[Swath documentation](docs/README.md)

- [Choose a job](docs/start-here.md) and see where Swath fits.
- [Run a large listing](docs/running.md), including stopping and resuming.
- [Read the field guide](https://varve.io/swath/field-guide/), which follows a [2026-11-15 NOAA run](docs/internals/measurements.md#a-public-bucket-for-the-home-page-noaa-gestofs-pds-2026-11-15).
- [Choose a source](docs/sources/README.md): Amazon S3 and S3-compatible stores, Google Cloud Storage, Azure Blob Storage, Vercel Blob, HDFS (experimental), and local or mounted filesystems.
- [Use Swath from Go](docs/library.md). The experimental `github.com/varveio/swath/source` package opens a directory or an address with the providers you import. Page, look up and walk entries within your process.
- [Check an S3 implementation’s listing](docs/sources/s3check.md) with `swath-s3check` in the `swath-tools` release archives.

To work on Swath, read the [contributor documentation](docs/internals/README.md) and
[CONTRIBUTING.md](CONTRIBUTING.md). [Apache-2.0](LICENSE); Swath is by [Varve](https://varve.io).
