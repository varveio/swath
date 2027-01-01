# swath 0.7.0-rc.1

<!-- Links are absolute and pinned to the tag: the release body does not resolve repository-relative links. -->

<!-- Maintainers, for the final 0.7.0:
1. Title this file `# swath 0.7.0`, and write 0.7.0 for 0.7.0-rc.1 in the first paragraph.
2. Remove the paragraph "This is a release candidate", and say of the Homebrew tap what the final does.
3. Change every `v0.7.0-rc.1` in a link to `v0.7.0`, and every `0.7.0-rc.1` image tag to `0.7.0`.
4. In CHANGELOG.md, rename `## Unreleased` to `## 0.7.0`; then the changelog link here ends in `#070`, not `#unreleased`.
5. Pin SeekParquet at its final release, and name it in CHANGELOG.md where it says `go/v0.6.0-rc.1`.
-->

## User-facing changes

Swath lists object stores and filesystems in parallel: it shows where the space went, and saves a sorted
Parquet inventory you can query without listing again. 0.7.0-rc.1 continues 0.6.0: the same commands and the
same dataset format, in which 0.6.0's datasets can still be read, and the changes below. The largest are `swath import`,
which makes a dataset from a store's own report, a live listing of HDFS, and more S3-compatible stores.
Some dates, values, addresses and file names are now read differently or refused, and interrupted runs are best
finished before you upgrade: see [Moving from 0.6.0](#moving-from-060).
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
  from and that it can lag the store, so the Go inventory view never says from it that a key is absent. `s3-metadata`,
  ORC reports, and reports or listings (`gcs-insights --staging` included) with over 102 overlapping files, or with
  a file out of order in a group over 5 million rows or 4 GiB, need the `duckdb` command line
  ([swath import](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/commands/swath-import.md)).
  Each kind takes the connection and `--output-*` options that apply to it under the names `swath list` gives them.
  `swath import listing --partial` exits 3 when it commits a partial dataset, as a partial listing does; in Go the
  error matches `command.ErrIncomplete`. A local S3 Inventory report's files are checked against the size and MD5 in
  its manifest, and `swath import listing DIR` refuses a directory with `.parquet` files in subdirectories,
  except `-o` itself and those it leaves out with a warning: ones whose name starts with `_` or `.`, and finished
  datasets.
- **`swath list` and `swath du` read a live HDFS namespace** (experimental) over WebHDFS: `hdfs://NAMESERVICE/path`
  with `--hdfs-namenode URL`. An interrupted dataset run resumes
  ([HDFS](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/sources/hdfs.md)).
- **S3-compatible stores.** `b2://`, `r2://` and `t3://` (or `tigris://`) name a bucket on Backblaze B2, Cloudflare
  R2 or Tigris without an endpoint URL. The `endpoint_url` of an AWS profile is followed, as in the AWS CLI.
  `--s3-credentials-file` reads another credentials file, and refuses one it cannot read.
  DigitalOcean Spaces, Backblaze B2, Wasabi, TrueNAS and Apache Ozone were listed and checked, and the faults that
  turned up in Swath are fixed
  ([S3-compatible endpoints](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/sources/s3-endpoints.md)).
- **Buckets that let you list only some folders.** `--include 'raw/2025/**' --include 'raw/2026/**'` works where the
  store refuses their shared prefix `raw/` but allows the folders: Swath lists each on its own, into one dataset.
  A bucket whose policy has a condition on `s3:prefix` can be listed from its root. A listing no longer fails at
  its start because one folder in the bucket is denied. On S3, a denied folder that holds the listing's last keys still
  fails the run.
- **`swath list --no-sort`** writes text rows as they are listed, in no order. Nothing spills, and memory does not
  grow with the listing, but for a folder that the source reads whole
  ([swath list](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/commands/swath-list.md)).
- **One way to write sizes, durations and times**, on every option of every command. Sizes take `P` and `E`
  and fractions of a byte (`1.1K`), durations may have spaces (`1h 30m`), and a time may be `now`, `now-7d` or
  `2026-01-01 12:00 UTC`
  ([sizes](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/commands/swath.md#sizes-and-durations),
  [times](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/commands/swath.md#times)).
- **Fewer ways to lose a file.** `--overwrite` refuses to replace a dataset of another schema. An output is refused
  when it is a file the same command reads. A text output file is installed only when the run's rows reconcile and it
  was not stopped.
- **A listing ends** after about a minute when a store's answer never parses, as when a proxy sends its own error
  page. It asked again until `--stall-timeout`, or without end while other requests progressed.
  On Linux without a route to the name server, a bucket command now stops as `unreachable` after 30 seconds, as
  documented, not at `--stall-timeout`.
- **Secrets.** A secret typed in an address is `[redacted]` in messages, reports and run records, also where the address
  is mistyped and refused, and in what `swath show` prints. What is still shown as typed, such as a local file's name, is in
  [Command line](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/commands/swath.md#command-line). Errors no longer
  show a GCS or Azure page token, or the stderr of `--s3-bearer-token-command`, and an Azure read or write of a dataset
  no longer follows a redirect to another host.
- **The Go library** (experimental). `source.Protocols`, `DecodeOptions` and `ExpandAlias` let a program offer every
  store Swath reads without code for each; `command.ListOptions.Connection` gives a listing the options of a live
  read; `command.Import` runs an import, and the new package `report` checks an import request from someone else.
  `refresh.ReadPatch` and `refresh.ApplyPatch` refresh a dataset from a source read on another machine.
  `objfile/remote` reads a dataset in a public bucket without credentials, and reads `s3://` with `AWS_CA_BUNDLE` or
  the profile's `ca_bundle` set, which failed. `reader/view` reads HDFS and external listings as trees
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

The first is for before you upgrade. The rest are most disruptive first.

- **Finish interrupted runs with 0.6.0 first.** A run that was killed while 0.6.0 committed a part can be refused on resume
  by this version (`the journal's last record is damaged or torn`), on every platform, because the two write different
  Parquet bytes for the same rows; no data is lost, and 0.6.0 can still finish it. Also refused are a run whose recorded
  address is refused now, one with `U+FFFD` in an `--include` or `--include-regex`, and a `vercel://` run started with
  `--anonymous=false`, `--no-anonymous` or an empty `--endpoint-url=`.
  A run recorded with a size, duration or time that is refused now does resume, and keeps the time bounds it recorded.
- **An AWS profile with an `endpoint_url` is now followed.** With such a profile in use, an `s3://` listing went to
  Amazon S3 and now goes to that endpoint. `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true` turns this off.
- **A bare date is now that day in UTC**, whatever `TZ` is. It was local midnight. `--modified-since 2026-01-01`
  starts at 00:00 UTC, and `--modified-until 2026-01-01` includes the whole day, where it ended at the day's first
  instant. The same command can select other objects.
- **A time of day needs a zone.** `2026-01-01T12:00:00` was read as local time and is now refused; the message shows
  what to type, with `Z` or an offset.
- **Some sizes, durations and times that 0.6.0 read are refused:**
  - a space or line break around a value, or more than one space before its unit;
  - `.5G`, `5.G`, `.5h`, `1.h`, and the Kelvin sign as `K`;
  - a signed duration (`+5m`), `0s`, and less than a nanosecond. A bare `0` still turns off `--max-duration`,
    `--stall-timeout`, `--spill-wait-timeout` and `--part-interval`;
  - `0` for `--request-timeout`, `--progress-interval`, `--modified-since` and `--modified-until`;
  - in `--modified-since` and `--modified-until`: `ms`, `us` and `ns`, a space in place of the `T` of a time with
    seconds, an offset past `+23:59`, more than nine digits of a second, and the year 0000.
- **Some bucket addresses are refused before any request.** `s3://BUCKET:PORT` and `s3://NAME:SECRET` are refused.
  `s3://TENANT:BUCKET`, a tenant's bucket on Ceph RGW, needs `--endpoint-url` or a configured endpoint, and
  [names Ceph allows](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/sources/s3.md#tenants).
- **An address with a signed URL's query is refused**, after `?` or `#`, percent-encoded or not; 0.6.0 took it for
  part of the prefix. `refresh.Prepare` refuses such a prefix too.
- **A URL, or a mistyped one, is no longer taken for a local path.** Every option that takes a local path refuses a URL.
  They, SOURCE and `-o` also refuse one typed without its two slashes (`s3:/b/p`, `s3:b/p`, `https:/…`) or without its
  colon (`s3//b/p`), and a path that starts as an address with a credential does (`NAME:SECRET@b`, `//NAME:SECRET@b`,
  `s3/NAME:SECRET@b`). `swath list DIR -o s3//b/p` made a local directory of that name. A few real local paths have such a
  form, such as `user@host:dir@snap`: write `./` before the name, or give its full path, which one that starts with `//`
  needs.
  `--output-endpoint-url` takes only an `http` or `https` URL.
- **An output that is a file the same command reads is refused** (exit 2, before any request): a `--report`, a text `-o` or a
  `--trace` that is the SOURCE file, or a file given to `--seed-from`, `--gcs-credentials-file`, `--ca-bundle` or another
  option, under any spelling or through a link. The file was replaced. Give the output another name.
- **`swath du --from-dataset` refuses a filter the dataset cannot answer** (exit 2). On a dataset listed with
  `--metadata names`, `--min-size` and `--max-size` answered 0 objects, and `--modified-since` and `--modified-until` kept
  every object. List again without `--metadata names` to filter by size or time. Where only some objects have no size, a
  size filter now counts them, in `objects` and in `size_missing`, in a live listing too.
- **A listing whose sizes sum to 2^63 bytes or more is not saved.** With `-o DIR` it exits 1, cause `object_bytes_limit`,
  and cannot be resumed; 0.6.0 committed a dataset with a negative total. Look for a wrong size in the source, such as a
  sparse file, which counts at its full length, or list less of it.
- **`--overwrite` refuses a dataset of another schema** (exit 2), as where the directory holds a listing of a local tree and
  the new run lists a bucket, or the same bucket with `--all-versions`. It was replaced. Write to a new directory.
- **Amazon's keys are refused at Backblaze B2, Cloudflare R2 and Tigris host names** (`AKIA…`, `ASIA…`), before a request
  carries their ID there. Give that store's own keys. `--s3-compat s3` and `r2` are refused at a B2 host name, and `b2` at
  a Tigris one: leave the option out.
- **An option that `vercel://` or a local source does not take is refused whatever its value** (exit 2): `--anonymous=false`,
  `--no-anonymous` and `--endpoint-url=` with `vercel://`, and `--seed-from=` with a local source. 0.6.0 ignored them in
  these forms. Leave the option out.
- **`swath resume --report FILE` exits 1**, not 0, when it has to leave an existing FILE as it was: that file may be
  an earlier attempt's report.
- **Scripts that read the report's class.** An option that a Vercel Blob or local source does not take is now of class
  `usage`, not `refused`. The exit code is still 2.
- **Listings with `U+FFFD` in an `--include` or `--include-regex`** record a shorter prefix than before.
- **`swath show`** says that a run is still writing, where it called it interrupted, and `show -v` names places the
  listing could not read.
- **A listing of a bucket in another region that saved nothing leaves nothing behind**, so the corrected command
  runs on the same `-o`.
- **A time that counts back** (`7d`) counts from the instant the run starts, not from the start of that second.
- **Go programs.** What one provider alone reads in `source.Options` moved into a group: `Region`, `PathStyle`,
  `Profile`, S3's `CredentialsFile` and `S3Compat` are now `S3.Region`, `S3.PathStyle`, `S3.Profile`,
  `S3.CredentialsFile` and `S3.Compat`; GCS's `CredentialsFile` and `UserProject` are in `GCS`; `AzureRefuseHNS` is
  `Azure.RefuseHNS`. The connection fields of `command.ListOptions` are gone: set `Connection` to a pointer
  to a `source.Options`. With an S3 endpoint, set `S3.PathStyle` too if the store needs it: it is not on by default
  ([Write a listing from Go](https://github.com/varveio/swath/blob/v0.7.0-rc.1/docs/go/write-a-listing.md)).
  A `source.Options` can no longer be compared with `==`.
  - `command.List` with a `Connection` on `s3://` and no `Endpoint` fails with `command.ErrUsage` when
    `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL` or the profile's `endpoint_url` is set: set `Endpoint`. A `Connection` also
    leaves FIPS and dual-stack endpoints off, whatever the environment says, unless `S3.FIPS` and `S3.DualStack` are set.
  - A page of an inventory (`reader/view`) fails with `listing.ErrInvalidPage` where the object at exactly a child prefix's
    key (`a/`) has an invalid value, such as a negative size.
  - `reader/view` refuses a page token whose cursor lies below a child of the level, with `listing.ErrInvalidToken`. It
    never issued such a token for that level.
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
  `gcs-inventory` ran on real reports of 11,958 to 5,927,718 objects, and every row equaled its source on 13 columns.
  The pull request describes those runs ([#901](https://github.com/varveio/swath/pull/901)); the repository has no record
  of them. `s3-metadata` is tested on the table AWS wrote for a versioned scratch bucket, which the repository holds
  ([test data](https://github.com/varveio/swath/tree/v0.7.0-rc.1/internal/importer/s3metadata/testdata)).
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
- **With `--anonymous`, an S3 listing still loads the AWS configuration**, as in 0.6.0, and fails with `could not obtain
  credentials (AWS configuration)` when it is broken: `AWS_PROFILE` names a profile that is missing, the credentials file
  has half a key pair, or a role's `source_profile` is missing. To list a public bucket anyway, leave that
  configuration out of the one command:

  ```sh
  env -u AWS_PROFILE AWS_CONFIG_FILE=/dev/null AWS_SHARED_CREDENTIALS_FILE=/dev/null \
    swath list s3://noaa-gestofs-pds/stofs_2d_glo.20230113/ --anonymous --s3-region us-east-1
  ```

  `AWS_CONFIG_FILE` and `AWS_SHARED_CREDENTIALS_FILE` name the files that AWS programs read. Here they name an empty one
  for this command only: nothing under `~/.aws` is changed or needs to be. Keep `--anonymous`: without it the
  command still signs with other credentials it finds, such as `AWS_ACCESS_KEY_ID`. Give `--s3-region`, and
  `--endpoint-url` or `--ca-bundle` where the profile set one. The example is for Linux and macOS. On Windows, unset
  `AWS_PROFILE` and set both variables to the path of a new, empty file, in a terminal you then close.
- **The total of `swath du` and of a listing to text is not checked** against the limit of 2^63-1 bytes that a saved
  listing is: past it they still print a negative size and exit 0.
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
