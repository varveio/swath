[![CI](https://github.com/varveio/swath/actions/workflows/ci.yml/badge.svg)](https://github.com/varveio/swath/actions/workflows/ci.yml)

# Swath

**Parallel listing and inventory for object stores and filesystems.**

See what's taking up space in a bucket or a directory, and save a sorted Parquet inventory you can query
without listing again. Swath reads listing metadata only; it never reads, changes, or deletes what it lists.

> **Want cost estimates, tags, and a persistent record?** Swath is the listing engine behind
> [**Varve**](https://github.com/varveio/varve)—offline `du`, monthly bucket prefix costs, descriptions and
> inheritable tag rollups, filename-pattern summaries, and a browser UI over saved inventories.

![swath du s3://1000genomes: the largest prefixes of the bucket at any depth, each under its parent with its size, object count, share of the total as a bar, and newest object](site/readme/hero.png)

Where 697 TiB sits in a public genomics bucket: 477,714 objects totaled in 3.5 seconds on a 4-vCPU cloud VM
([how this was measured](docs/internals/measurements.md#the-home-pages-lead-view-1000genomes-2026-11-16)).

## Install and try

With Docker, this lists the public bucket above from your terminal, with no account:

```bash
docker run --rm -t ghcr.io/varveio/swath:0.4.0 du s3://1000genomes --anonymous --s3-region us-east-1
```

`--anonymous` sends no credentials, and `-t` gives `swath` a terminal to draw the view on.

To install Swath 0.4.0, run `brew install varveio/tap/swath` on macOS or Linux
([Homebrew](https://swath.varve.io/docs/install.html#homebrew)), or follow the steps for
[Linux](https://swath.varve.io/docs/install.html#linux),
[macOS](https://swath.varve.io/docs/install.html#macos) or
[Windows](https://swath.varve.io/docs/install.html#windows), or
[build it from source](https://swath.varve.io/docs/install.html#build-from-source). Swath is pre-1.0, so flags
and schemas can still change between releases.

Then try it on a directory of yours, or a bucket:

```bash
swath du ~/Downloads             # replace with any directory
swath du s3://bucket/prefix/     # also gs://bucket/prefix/ or az://account/container/prefix/
```

Listing a bucket makes billable API requests. For S3, `--s3-region REGION` names the bucket's region;
[sources and credentials](https://swath.varve.io/docs/sources/) covers authentication.

## Save an inventory, query it with SQL

`swath list -o DIR` writes a sorted Parquet dataset in the
[SeekParquet](https://github.com/varveio/seekparquet) profile—plain Parquet files with manifest key bounds and
page indexes that [DuckDB](https://duckdb.org/), Spark, pyarrow, and [Varve](https://github.com/varveio/varve)
read directly. Here it is on a public prefix of 5,252 objects, queried with DuckDB:

```bash
swath list s3://noaa-gestofs-pds/stofs_2d_glo.20230113/ -o noaa --anonymous --s3-region us-east-1
swath show noaa                    # confirm it says "complete" before querying
swath du --from-dataset noaa       # this inventory's sizes, without listing again

duckdb -c "SELECT regexp_extract(key, '\.(\w+)$', 1) AS ext, count(*) AS objects,
                  format_bytes(sum(size)::BIGINT) AS bytes
           FROM 'noaa/data/*.parquet' GROUP BY ext ORDER BY sum(size) DESC"
```

An inventory is the result of one live listing, not a point-in-time snapshot of a source that changes during
the run. [Query an inventory](https://swath.varve.io/docs/query.html) has more queries, pandas and Spark.

In one live run with `--workers 2048`, Swath 0.4.0 wrote a sorted Parquet inventory of 1.09 billion S3 objects
in 238 seconds on one 64-vCPU VM. The [field guide](https://swath.varve.io/field-guide/) walks through how
dynamic key-range splitting listed 37M S3 objects in 60.9 seconds on a 4-vCPU VM (39,016 requests).

## Go further

The documentation is at [swath.varve.io](https://swath.varve.io/):

- [Start here](https://swath.varve.io/docs/start-here.html): pick a job, and when Swath fits.
- [Run large listings](https://swath.varve.io/docs/running.html): a bucket of your own, start to finish,
  with stopping and resuming.
- [Sources](https://swath.varve.io/docs/sources/): Amazon S3 and S3-compatible stores, Google Cloud Storage,
  Azure Blob Storage, Vercel Blob, and local or mounted filesystems, with what each supports.
- [Use Swath from Go](https://swath.varve.io/docs/library.html) (experimental): package
  `github.com/varveio/swath/source` opens a bucket or container from its address (`source.Open`, with the
  providers the program imports) or a directory, and pages, looks up and walks it live, with no `swath` process.
- [Check an S3 implementation's listing](https://swath.varve.io/docs/sources/s3check.html): `swath-s3check`, in
  the `swath-tools` release archives from 0.5.0, checks how an S3-compatible store answers listing requests,
  for those who build one.

To work on Swath, read the [contributor documentation](docs/internals/README.md) and
[CONTRIBUTING.md](CONTRIBUTING.md). [Apache-2.0](LICENSE); Swath is by [Varve](https://varve.io).
