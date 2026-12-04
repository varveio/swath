[![CI](https://github.com/varveio/swath/actions/workflows/ci.yml/badge.svg)](https://github.com/varveio/swath/actions/workflows/ci.yml)

# Swath

**Parallel listing and inventory for object stores and filesystems.**

Find what takes up space in a bucket or directory. Swath reads listing metadata and leaves source contents untouched. Save a sorted Parquet inventory to query it offline.

> **Want cost estimates, tags, and a persistent record?** Swath is the listing engine behind
> [**Varve**](https://github.com/varveio/varve)—offline `du`, monthly bucket prefix costs, descriptions and
> inheritable tag rollups, filename-pattern summaries, and a browser UI over saved inventories.

![swath du s3://1000genomes: the largest prefixes of the bucket at any depth, each under its parent with its size, object count, share of the total as a bar, and newest object](site/readme/hero.png)

On 2026-11-16, build `a07cba64` totaled 477,714 objects (697 TiB) in 3.5 seconds in one anonymous listing of `1000genomes` in us-east-1. The 4-vCPU cloud VM had 7.7 GiB RAM and no competing listing.
[Command, terminal and timing](docs/internals/measurements.md#the-home-pages-lead-view-1000genomes-2026-11-16).

## Install and try

[Install Swath 0.4.0](docs/install.md) with [Homebrew](docs/install.md#homebrew) or a release archive for
[Linux](docs/install.md#linux), [macOS](docs/install.md#macos) or [Windows](docs/install.md#windows).
You can also [run the container image](docs/guide/run-the-container.md) or [build a particular revision](docs/guide/build-from-source.md).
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
docker run --rm -t ghcr.io/varveio/swath:0.4.0 du s3://1000genomes --anonymous --s3-region us-east-1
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

[Query a listing](docs/query.md) with DuckDB, pandas or Spark, [total saved rows](docs/totals.md#totals-from-a-saved-dataset) or [import them into Varve](https://github.com/varveio/varve/blob/main/docs/guide/import-a-listing.md). After a refresh, [read the selected snapshot](docs/format/manifest.md), which can select slices of parts. [5,252-object NOAA prefix example](docs/dataset.md#the-swath-extension).

The [field guide](https://swath.varve.io/field-guide/) follows the 2026-11-15 NOAA run that wrote 37,064,981 objects in 60.9 seconds on a shared 4-vCPU VM (39,016 requests). Two other sorted runs took 62.1 and 128.3 seconds, the latter on a loaded host. On 2026-11-17, Swath 0.4.0 wrote 1,091,787,122 S3 objects in 238 seconds at 2,048 workers on a 64-vCPU VM. The two 32-vCPU sorted runs took 289 and 338 seconds. [Commands, conditions and results for these runs](docs/measurements/listing-runs.md).

## Go further

[Swath documentation](docs/README.md)

- [Choose a job](docs/start-here.md) and see where Swath fits.
- [Run a large listing](docs/running.md), including stopping and resuming.
- [Choose a source](docs/sources/README.md): Amazon S3 and S3-compatible stores, Google Cloud Storage, Azure Blob Storage, Vercel Blob, and local or mounted filesystems.
- [Use Swath from Go](docs/library.md). The experimental `github.com/varveio/swath/source` package opens a directory or an address with the providers you import. Page, look up and walk entries within your process.
- [Check an S3 implementation’s listing](docs/sources/s3check.md) with `swath-s3check` in the `swath-tools` archives from 0.5.0.

To work on Swath, read the [contributor documentation](docs/internals/README.md) and
[CONTRIBUTING.md](CONTRIBUTING.md). [Apache-2.0](LICENSE); Swath is by [Varve](https://varve.io).
