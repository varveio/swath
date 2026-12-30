# swath 0.7.0-rc.1

<!-- Links are absolute and pinned to the tag: the release body does not resolve repository-relative links. -->

## User-facing changes

Swath lists object stores and filesystems in parallel: it shows where the space went, and saves a sorted
Parquet inventory you can query without listing again. 0.7.0-rc.1 continues 0.6.0: the same commands and the
same dataset format, a 0.6.0 dataset reads as before, and the changes below. The largest are `swath import`,
which makes a dataset from a store's own report, a live listing of HDFS, and more S3-compatible stores.
[Start here](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/start-here.md); the documentation is also
at [varve.io/swath](https://varve.io/swath/).

This is a release candidate, a rehearsal of the publish path, which has a third image for the first time. Its
binaries report `0.7.0-rc.1`; it is published as a GitHub pre-release, and its images carry only the
`0.7.0-rc.1` tags, with no `latest` and no `0.7`. It is not promoted: 0.7.0 will be a fresh build
([Release candidates](https://github.com/varveio/swath/blob/v0.7.0-rc.1/RELEASING.md#release-candidates)).

- **`swath import` makes a dataset without listing the store** (experimental). It converts an AWS S3 Inventory
  report (`s3-inventory`), an AWS S3 Metadata live inventory table (`s3-metadata`), a Google Cloud Storage
  inventory report (`gcs-inventory`) or Storage Insights dataset (`gcs-insights`), an HDFS NameNode image
  (`hdfs-fsimage`), or a Parquet listing another tool made (`listing`). The dataset records what it was made
  from and that it can lag the store, so the Go inventory view never says from it that a key is absent. Some
  kinds, and reports that are out of order, need the `duckdb` command line
  ([swath import](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/commands/swath-import.md)).
- **`swath list` and `swath du` read a live HDFS namespace** (experimental) over WebHDFS: `hdfs://NAMESERVICE/path`
  with `--hdfs-namenode URL`. An interrupted dataset run resumes
  ([HDFS](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/sources/hdfs.md)).
- **S3-compatible stores.** `b2://`, `r2://` and `t3://` (or `tigris://`) name a bucket on Backblaze B2, Cloudflare
  R2 or Tigris without an endpoint URL. The `endpoint_url` of the AWS profile in use is now the S3 endpoint, as in
  the AWS CLI. `--s3-credentials-file` reads another credentials file. DigitalOcean Spaces, Backblaze B2, Wasabi,
  TrueNAS and Apache Ozone were listed and checked, and the faults that turned up in Swath are fixed
  ([S3-compatible endpoints](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/sources/s3-endpoints.md)).
- **Buckets that let you list only some folders.** `--include 'raw/2025/**' --include 'raw/2026/**'` works where the
  store refuses their shared prefix `raw/` but allows the folders: Swath lists each on its own, into one dataset.
  A bucket whose policy has a condition on `s3:prefix` can be listed from its root. A listing no longer fails at
  its start because one folder in the bucket is denied.
- **`swath list --no-sort`** writes text rows as they are listed, in no order. Nothing spills, and memory does not
  grow with the listing
  ([swath list](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/commands/swath-list.md)).
- **Fewer ways to lose a file.** `--overwrite` refuses to replace a dataset of another schema. A `--report` of
  `swath resume` or `swath import` no longer replaces a file the run reads. A text output file is installed only
  when the run's rows reconcile and it was not stopped.
- **A listing ends** after about a minute when a store's answer never parses, as when a proxy sends its own error
  page. It asked again until `--stall-timeout`, or without end while other requests progressed.
- **Secrets.** Errors no longer show a GCS or Azure page token, or the stderr of `--s3-bearer-token-command`, and an
  Azure read or write of a dataset no longer follows a redirect to another host.
- **The Go library** (experimental). `source.Protocols`, `DecodeOptions` and `ExpandAlias` let a program offer every
  store Swath reads without code for each; `command.ListOptions.Connection` gives a listing the options of a live
  read; `command.Import` runs an import, and the new package `report` checks an import request from someone else.
  `refresh.ReadPatch` and `refresh.ApplyPatch` refresh a dataset from a source read on another machine.
  `objfile/remote` reads a dataset in a public bucket without credentials. `reader/view` reads HDFS and external
  listings as trees
  ([Use Swath from Go](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/library.md)).
- **Install.** Two archives per target (`linux_amd64`, `linux_arm64`, `darwin_amd64`, `darwin_arm64`,
  `windows_amd64` and `windows_arm64`), named and laid out as in 0.6.0, with signed darwin and Windows binaries,
  `SHA256SUMS`, cosign signatures, an SPDX SBOM and build provenance. A third image is new:
  `ghcr.io/varveio/swath-import:0.7.0-rc.1`, which is Swath with DuckDB and the extensions `swath import` loads,
  beside `ghcr.io/varveio/swath:0.7.0-rc.1` and `ghcr.io/varveio/swath-replay:0.7.0-rc.1`. The Homebrew tap stays
  on the published final
  ([Run the container image](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/guide/run-the-container.md)).

Every change is in the
[changelog](https://github.com/varveio/swath/blob/v0.7.0-rc.1/CHANGELOG.md#unreleased).

### Moving from 0.6.0

- **An AWS profile with an `endpoint_url` is now followed.** With such a profile in use, an `s3://` listing went to
  Amazon S3 and now goes to that endpoint. `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true` turns this off.
- **Finish interrupted runs with 0.6.0 where you can.** This version builds with a newer Parquet encoder, whose parts
  differ in bytes, not in rows. A resume that must write a part again byte for byte can refuse a run 0.6.0
  started. A run recorded with an option its source does not take is refused too: `--anonymous`,
  `--endpoint-url` or `--all-versions` in any form with `vercel://`, or `--seed-from` with a local source.
- **Listings with `U+FFFD` in an `--include`** record a shorter prefix than before, so an interrupted run or a dataset of
  an older version with such an include starts afresh.
- **Scripts that read the report's class.** An option that a Vercel Blob or local source does not take is now of class
  `usage`, not `refused`. The exit code is still 2.
- **Go programs.** What one provider alone reads in `source.Options` moved into a group: `Region`, `PathStyle`,
  `Profile`, S3's `CredentialsFile` and `S3Compat` are now `S3.Region`, `S3.PathStyle`, `S3.Profile`,
  `S3.CredentialsFile` and `S3.Compat`; GCS's `CredentialsFile` and `UserProject` are in `GCS`; `AzureRefuseHNS` is
  `Azure.RefuseHNS`. The connection fields of `command.ListOptions` are gone: set `Connection` to a
  `source.Options`. With an S3 endpoint, set `S3.PathStyle` too if the store needs it: it is not on by default
  ([Write a listing from Go](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/go/write-a-listing.md)).
- **`swath-replay`** fails a request whose fixture read fails, where it read the bytes again.

## Evidence

The release pipeline publishes a tag only after these gates pass
([Releasing swath](https://github.com/varveio/swath/blob/v0.7.0-rc.1/RELEASING.md#what-gates-a-release)); the
results are in the `ci.yml` run of the push to `main` at the tagged commit and in the tag's `release.yml` run.

- `ci.yml` on `main` at that exact commit: `go vet` and the race tests of the module, SeekParquet conformance, the
  tests on Linux ARM64, macOS and Windows, cross-builds of the six targets, the images built and smoked, and the
  acceptance suite on the six targets
  ([testing](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/internals/testing.md#go-jobs-per-push)).
- `release.yml` on the tag: the race tests again from a cold cache, an outside project's build of the module, the
  license gate, and a smoke of each pushed image at its digest, the import image's with its own DuckDB. The release
  stays a draft until its signatures and attestations verify against the published assets.
- **Imports against the real services**, by hand and not in CI. `gcs-insights` on a bucket of 5,842,323 objects took
  39.2 s with the query not cached, on 4 CPUs, and gave BigQuery's row count, bytes and hashes
  ([2026-12-24](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/internals/measurements.md#gcs-insights-result-pages-read-in-parallel-2026-12-24)).
  `gcs-inventory` ran on real reports of 11,958 to 5,927,718 objects, and every row equaled its source on 13 columns
  ([#901](https://github.com/varveio/swath/pull/901)). `s3-metadata` is tested on the table AWS wrote for a versioned
  scratch bucket ([#893](https://github.com/varveio/swath/pull/893)).
- **HDFS.** A live listing of a one-node Hadoop 3.4.1 cluster, 1,266 entries, matched the import of the same
  namespace's image in every column but `block_count`
  ([Service evidence](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/sources/hdfs.md#service-evidence)).
- **S3-compatible stores.** What ran on each, with counts, is in
  [What has run against the real service](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/measurements/provider-runs.md#what-has-run-against-the-real-service).
- **Large listings.** The five public buckets of 0.70 to 10.29 billion objects were listed with 0.6.0
  ([Measured listing runs](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/measurements/listing-runs.md)).
  No listing of that size has run on this version.

## Limits and known issues

- **Experimental.** `swath import`, HDFS and every library package may change in any release.
- **An imported dataset is as old as its report.** A refresh (`refresh.Prepare`) refuses a dataset of `swath import listing`,
  and Varve 0.3.0 cannot read an imported dataset, which has no listing times.
- **Not tried:** a delegation token, https, a real failover or a large namespace on HDFS; the image of a production
  HDFS cluster; `r2://` on a real account; and a signed `t3://` listing.
- **`gcs-inventory`** imports live objects only, from Parquet reports. `swath import hdfs-fsimage` holds an index of the
  whole namespace in memory, some 350 bytes for each inode.
- **A saved inventory of several billion objects** can be too large for one whole-inventory total from Go
  (`Walk`, `Summarize`) or `swath du --from-dataset`: the reader keeps at most 1 GiB of key indexes for an open dataset
  and fails past it. By calculation that is about 3.9 billion rows with keys of 100 bytes, fewer with longer keys
  ([#500](https://github.com/varveio/swath/issues/500)).
- **Unchanged since 0.6.0:** S3 directory buckets, access points and Outposts are not listed; folder walks hold a
  folder whole in memory; Backblaze B2 takes no dataset output; and versions listings of S3-compatible stores are
  not checked for a final page that ends early ([#265](https://github.com/varveio/swath/issues/265)).
- Archives are built for the six targets above only; images are linux only.
- Swath publishes the complete result of the live listing it performed. It is not a point-in-time snapshot
  of a bucket that changes during the run.
- The rest, and what has not been measured, is in
  [Known limits](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/guide/known-limits.md).
