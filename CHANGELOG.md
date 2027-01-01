# Changelog

Notable changes per release. The human summary of the current release is in the
[release notes](docs/ops/dev/RELEASE_NOTES.md).

## Unreleased

### Added

- `reader.Dataset.CheckPartSchema` checks one part's columns against the dataset's schema without opening the others.
- An Azure dataset's manifest says whether the storage account's namespace is `flat` or `hierarchical`
  (`source.namespace`, `reader.SourceInfo.Namespace`), and so does a live walk's `listing.WalkSummary.Namespace`
  (experimental). Both leave it out when the account did not say, `--azure-assume-flat` included.
- `swath list` and `swath du` read a live HDFS namespace (experimental): `hdfs://NAMESERVICE[/path]` with
  `--hdfs-namenode URL` for each NameNode, over WebHDFS. The rows are those of `swath import hdfs-fsimage`, but for
  `block_count` and, through an HttpFS gateway, `link_target`, which holds the last name of a link's target alone. A user
  is taken from `HADOOP_USER_NAME`, and a cluster with Kerberos takes a delegation token from `HDFS_DELEGATION_TOKEN`,
  over `https` only. A directory below the one listed that refuses the user leaves the listing `partial` (exit 3); the
  one listed fails it. `swath resume` continues an interrupted dataset run, and still reports the directories the
  earlier attempts could not read. `command.ListOptions` gains `HDFSNameNodes`.
- `--include` and `--include-regex` work on a bucket that refuses to list the prefix the includes share but allows the
  folders below it. On S3, GCS and flat Azure, when the includes name folders below that prefix (`--include
  'raw/2025/**' --include 'raw/2026/**'`), swath asks for the shared prefix once, for one key, before it starts. If the
  store answers, the run is what it was; on `access_denied` it lists each folder on its own, in one run and one dataset,
  and never asks for the shared prefix again. A refused folder fails the run and is named. The bucket must allow listing
  at and below each folder. The dataset's `source` and `scope` stay the shared prefix; the run report says
  `invocation.narrowing: "narrowed_prefixes"` with the folders in `invocation.narrowed_prefixes`. `--sequential`, folder
  walks and Azure's hierarchical namespaces keep listing the shared prefix, and GCS with `--anonymous` fails as before
  (it answers 401). Such a run does not use `--seed-from` (warning `seed_from_unused`), and names the folders that hold
  no key (warning `prefix_not_found`, `output.empty_prefixes`).
- GCS and Azure: a page holding a key or a folder outside the prefix asked for stops the run, `protocol`, as on S3;
  `violations.raw_prefix` counts it on every range listing.
- A literal in `--include` or `--include-regex` that holds `U+FFFD` narrows the listing only up to it: narrowing past
  it could leave out keys that are not valid UTF-8. A dataset listed with such an include now records a shorter
  prefix, so an older one, or an interrupted run, starts afresh; a refused resume says so.
- `objfile/remote.Options.Anonymous` reads a dataset in a public bucket or container: `OpenWith` then sends no credentials,
  whatever the environment holds. `OpenDestination` refuses it.
- `objfile/remote.Options` gains `TLS` and `UserProject`.
- `--vercel-token-env NAME` (`swath list`, `du` and `resume`), `source.Options.Vercel.TokenEnv` and `source/vercel.Options.TokenEnv`
  name the variable that holds a Vercel Blob store's token, so that one environment can hold several stores' tokens. The name
  is `PREFIX_READ_WRITE_TOKEN`, as Vercel gives it; no other variable is read.
- `command.ListOptions.Connection` (experimental) takes the `source.Options` a program gives `source.Open`, so that one
  value reaches the same store in a live read and in a listing. A listing that could not keep to it is refused
  (`command.ErrUsage`), as for S3 without an `Endpoint` while `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL` or the profile's
  `endpoint_url` is set, which a listing reads and `source.Open` does not.
- `source.Protocols` and `source.DecodeOptions` (experimental) let a program offer every object store Swath reads without
  code for each: the first describes the linked providers' addresses and options (name, type, help,
  how sensitive a value is, and whether it can move requests to another host), the second turns option values given as
  text into `source.Options`. An option's name is the command's flag without a provider's prefix, with underscores:
  `region` for `--s3-region`. `Protocol.Capabilities` says whether a protocol can be listed, read live and refreshed, and
  `source.Options.CanRefresh` whether a connection can be refreshed. An option that may be given more than once
  (`Option.Repeated`) is decoded by `source.DecodeOptionValues`.
- `source/hdfs` (experimental), which `source/all` imports, adds HDFS to `source.Protocols` as a protocol that can be listed
  only: its options (`source.Options.HDFS`) are decoded and taken by `command.ListOptions.Connection`, and `source.Open`
  refuses the address with `listing.ErrUnsupported`.
- `source.ExpandAlias` and `source.ResolveAlias` (experimental) turn a `b2://`, `r2://`, `t3://` or `tigris://` address into
  the `s3://` address and options it stands for, as the command does. The first reads no environment, file or network and
  says when more is needed (`ExpandedAlias.Pending`); the second then finds the endpoint or region.
  `source.Protocol.Aliases` lists the addresses.
- `command.Import` (experimental) runs `swath import` from Go, as `command.List` runs a listing. `ImportResult.Committed`
  says whether the dataset was committed, also when a later step, such as writing the `--report` file, failed.
- `report` (experimental), a new package that links no cloud SDK, describes the `swath import` kinds and their options
  (`Formats`, `Lookup`), and checks a request that comes from someone else (`Validate`). Its zero `ValidationPolicy`
  refuses local paths, endpoints, named credentials, staging buckets and every version; `command.Import` applies it to
  the source and the kind's options. Its `Output`, `Report`, `WorkDir` and `DuckDBPath` are the program's own, not checked.
- More of the new Go API (experimental), by package:
  - `command`: `Import` takes `ImportOptions` and returns an `ImportResult`; its error is an `*ImportError`, which holds the
    result and matches the cause with `errors.Is` and `errors.As`.
  - `reader`: `Metadata.Origin` and `Metadata.OriginKind` say what a dataset was imported from: `OriginS3Inventory`,
    `OriginS3Metadata`, `OriginGCSInsights`, `OriginGCSInventory`, `OriginHDFSImage` or `OriginListing`.
  - `reader`: `SourceTime.Basis` is `SourceTimeReport` (the report states the time) or `SourceTimeStated` (the person who
    imported the listing did), and `Coverage.Consistency` is `ConsistencyEventual`.
  - `report`: a `Format` has its `Option`s, its `LocationSpec` (the addresses it takes) and its `ExternalTool` (whether it
    needs `duckdb`). `Validate` returns a `Validated`, whose `Schema` and `IsPinned` say what the import makes and whether
    its source is fixed. Its errors match `listing.ErrInvalidRequest`; that of an option is an `*OptionError`.
  - `source`: a `Protocol` has `AddressPart`s, `Option`s (`OptionType`, `OptionClass`), `Alias`es and `Capabilities`.
    `DecodeOptions` refuses an option with an `*OptionError`. `ExpandAlias` returns an `ExpandedAlias`, and `ResolveAlias`
    turns its `AliasLookup` into a `ResolvedAlias`, by `ResolveAliasOptions`.
  - `refresh`: a `Patch` lists its files as `PatchPart`s; `ReadPatchRequest` and `ApplyPatchRequest` are the two requests.
- `swath-replay --head-object` answers `HEAD` on the S3 route: HeadObject from the fixture, and HeadBucket. Without it a
  `HEAD` is still 405.
- `swath-replay --list-index-max-changes-per-page` sets how many directory changes a key page may hold and still be in the
  listing index (default 8, as before).
- `listing.SummaryOptions.Workers` (experimental) bounds the workers of an inventory's `Summarize`, each of which decodes
  its own pages, as `listing.WalkRequest.Workers` bounds a walk's. Zero is one for each processor, as before.
- `source.Options` gains what only listings had: a requester-pays, FIPS or dual-stack S3 bucket, an Azure account taken
  for flat, and `CABundle`, each also in its provider's own `Options`.
- `--s3-credentials-file FILE` (`swath list`, `du` and `resume`) reads another shared credentials file, as
  `source.Open` could. It stands for the default file also where a profile's `endpoint_url` is read, and in the key
  `b2://` sends Backblaze. A file that is not there, cannot be opened or is a directory is refused before any request
  (exit 2).
- `t3://BUCKET[/PREFIX]` (or `tigris://`) lists a bucket on Tigris: `s3://` with Tigris's endpoint, region and addressing,
  all of them recorded for a resume. Amazon's keys are refused at a Tigris endpoint before any request, as they are at a
  Backblaze B2 or Cloudflare R2 one.
- `b2://BUCKET[/PREFIX]` lists a bucket on Backblaze B2, in the region `--s3-region` or a configured B2 endpoint gives.
  Without either, Swath finds the region by sending your application key and secret to Backblaze.
- `r2://BUCKET[/PREFIX]` lists a bucket on Cloudflare R2, at a configured R2 endpoint or for the account
  `CLOUDFLARE_ACCOUNT_ID` names.
- `listing.ErrUnorderedLevel` and `listing.ErrNotFlat` (experimental) say why a call was refused: a level longer than one
  answer that the store does not promise in byte order (R2, Azure, Vercel Blob), and an Azure account whose namespace is
  hierarchical or cannot be established. Each such error of a live source still matches `listing.ErrUnsupported`, with
  the message it had. `command.List`'s error matches `ErrNotFlat` too.
- `refresh.ReadPatch` and `refresh.ApplyPatch` (experimental) make the snapshot `refresh.Prepare` makes in two halves, for a
  source read on another machine than the one that keeps the listing: `ReadPatch` lists the prefix against the base
  snapshot's manifest, writes the parts of its rows into a directory of its own, and returns a `Patch` that encodes as
  JSON (the base's digest, the prefix, the parts and the ranges they replace) beside the read's report; `ApplyPatch`
  checks the patch and its files as untrusted input (`refresh.ErrInvalidPatch`): its ranges and their places, the
  listing's filters, every part read in full and the new manifest within `ApplyPatchRequest.Limits`, before any part is
  installed, so that a refused patch leaves no file. It records each range's window within
  `ApplyPatchRequest.NotBefore` and `NotAfter`, by its own clock. The patch's files are read from a directory
  (`ApplyPatchRequest.PatchDir`) or through a `seekparquet.Source` (`PatchFiles`), for a caller that holds them open and
  must not have them opened again by path. `Prepare` is the two halves run in one process.
  `refresh.CheckPatchBase` refuses, before anything is read, a base snapshot `ApplyPatch` would refuse every patch of.
- `reader.RefreshedRange.Check` refuses, on its own, a refreshed range a manifest may not record.
- `swath list --no-sort` (`command.ListOptions.NoSort`; and `swath diag list --no-sort`) writes text rows as the listing hands them on, in no
  order, to stdout or to a `.tsv` or `.jsonl` file, compressed or not. No row is held to be sorted and nothing
  spills: memory is the pages in flight, each worker's formatted batch and the ranges waiting to be listed, not the
  listing's size (a provider that reads a folder whole holds that folder). Each row is written whole on its own
  line; the order is unspecified and changes between runs, and with `--all-versions` a key's versions need not be
  adjacent. Each range's keys are still checked, but only sorted output checks the whole stream: a key that two
  ranges list is written twice. A dataset, whose parts are sorted, refuses it, as do `--sort-buffer`,
  `--spill-budget`, `--spill-wait-timeout` and `swath diag list`'s spill and counted-plan options (exit 2). The
  report's `features.order` is false and `diagnostics.text.formatters` names the listing's workers (1 for the table);
  the sort buffer it reports, as a count's, is the one a sorted run would have and bounds nothing.
- `swath import s3-inventory` (experimental) converts an AWS S3 Inventory report (its `manifest.json`, local or
  `s3://`, with CSV, Parquet or ORC files) into the Swath dataset a listing of the bucket would write, without
  listing the bucket: the current objects, or with `--all-versions` every version and delete marker, sorted by key,
  and, when it can, a `cuts.txt` that `swath list --seed-from` takes. The manifest records the report under `origin` and no
  listing time (#789).
- A dataset `swath import s3-inventory` makes says what time it describes and how far to trust it:
  `extensions.swath.source_time` (`basis` `report` and `at`, the report's creation time) and `coverage.consistency`
  (`eventual`: the report can lack recent writes and deletes). `reader.Metadata.SourceTime` and `reader.Coverage.Consistency` read them. A listing's dataset
  has neither, and readers that do not know them ignore them. A source that states a time before 1970 or past
  year 9999 is refused, and an inventory view (`reader/view`) no longer proves a key absent from an imported dataset (#872).
  Outside the ranges a later refresh listed, such a dataset's `WalkSummary.Complete` and `TargetSummary.Complete` are now
  false, even for a target that holds only present objects. The `s3-metadata` and `gcs-insights` kinds record both
  members too, `at` the time AWS committed the table's snapshot or Cloud Storage took the dataset's; an S3 Metadata table
  without a snapshot has only `consistency`.
- `swath import s3-metadata` (experimental) converts a bucket's AWS S3 Metadata live inventory table into the Swath
  dataset a listing of the bucket would write, without listing the bucket: the current objects, or with
  `--all-versions` every version and delete marker. SOURCE is `s3://BUCKET` or a local copy of the table's directory.
  One snapshot is read (the current one, or `--snapshot ID`), and the manifest records it under `origin`; the table
  follows the bucket usually within an hour. It needs the `duckdb` command line with its `iceberg` and `avro` extensions,
  and `httpfs` and `aws` for `s3://BUCKET`.
- `swath import gcs-insights` (experimental) converts one bucket's rows of a Google Cloud Storage Insights dataset, read
  from its linked BigQuery dataset (`bq://PROJECT.DATASET`, with `--bucket`), into a dataset of the bucket's live objects,
  or with `--all-versions` of its live and noncurrent generations, without listing the bucket. BigQuery bills the bytes
  its queries scan; `--max-bytes-billed` (20 GiB) caps them. It reads up to 64 pages of the result at once, whatever
  `--workers` is, and waits out the project's quota on reading results. For a bucket too large for BigQuery to return sorted,
  `--staging gs://BUCKET/PREFIX` has BigQuery export the rows as files there, which are imported and then deleted;
  `--duckdb` names the command that sorts those that cannot be merged. The manifest's `origin` records the snapshot
  (`reader.OriginGCSInsights`).
- `swath import gcs-inventory` (experimental) converts a Google Cloud Storage inventory report, its manifest local or at
  `gs://BUCKET/PATH`, into a dataset of the bucket's live objects, without listing the bucket and without BigQuery. The
  report must be in Parquet. Its shards are merged as they are read; more than 102 that overlap, or more than 5 million
  rows in a group with one out of order, need the `duckdb` command line (1.5 or later); `--mode`, `--seed-from` and
  `--duckdb` are `s3-inventory`'s. The manifest records the report's snapshot as `source_time` and under `origin`
  (`reader.OriginGCSInventory`), and `consistency` `eventual`. Noncurrent generations are counted and left out. Unless
  `duckdb` sorts the report, a shard in a bucket is copied to disk only while it is read, as is a file of an `s3://`
  report.
- `swath import hdfs-fsimage` (experimental) converts an HDFS NameNode image (an fsimage file, as
  `hdfs dfsadmin -fetchImage` saves it) into a dataset of the namespace's files, directories and symlinks, without
  contacting the cluster. The schema is new: `swath/hdfs-entries/v1` (`reader.HDFSEntriesV1`, `reader.DecodeHDFSEntry`).
  `--hdfs-nameservice` names the source, `hdfs://NAME`; `--hdfs-version-file` checks the image against the NameNode's
  VERSION file and records its cluster and block pool. The import indexes the whole namespace in memory, some 350 bytes
  for each inode. The manifest's `origin` (`reader.OriginHDFSImage`) records the image's last transaction, and there is
  no `source_time`: an image states none.
- `swath import` to a bucket uploads each part as it is encoded, as `swath list` does, and keeps none on disk.
  The `--report` file counts the uploads it could not delete (`orphans_left`) or prove its own (`orphans_unproven`).
- `swath import listing` (experimental) converts a listing another tool made, in Parquet, of a source Swath does not list.
  Its datasets have a new schema, `swath/external-entries/v1`: a path and a kind, with a size, time and link target where
  known, and the listing's other columns kept as typed extra columns that the manifest names. `swath show`,
  `swath du --from-dataset` and `reader/view` read them; refresh refuses them. In Go, `reader.ExternalV1` and
  `reader.DecodeExternalEntry`.
- `reader/view` (experimental) reads the inventories of `swath/hdfs-entries/v1` and `swath/external-entries/v1` as trees:
  files, directories and links, with no space on disk (`AllocatedBytes` and `KnownAllocatedBytes` are always nil). A hard
  link of an external listing is the new kind `listing.KindHardlink`, of 0 bytes, with the name it links to in
  `LinkTarget`, and `reader/du` does not count it; a folder that has no row of its own is still a child of its parent's
  page. `reader.SchemaSpec` gains `EntryModel` (`EntryObject`, `EntryLocal` or `EntryTree`), `SourceKind` and
  `RowsAreCurrentObjects`, which is false where the manifest's row count is not a count of objects.
- Every `swath import` kind ends and reports as `swath list` does:
  - the closing lines are a listing's result line and what the dataset was made from, in place of
    `imported N rows into OUT`, and `-v` prints a start line; the `start` and `outcome` events of `--log-format json` have
    a listing's members;
  - the `--report` file has `report_version`, `build`, `attempt` and `outcome` (status, error, exit code), so a failed
    import no longer reads as an empty one, and `s3-inventory`'s has `counts`;
  - exit codes are a listing's: an `-o` that may not be written exits 2 with the `--overwrite` hint, a full disk 74, an
    unresolved bucket manifest 75, and a signal 130 or 143, where each exited 1;
  - a `--seed-from` or `--duckdb` that cannot be used, and `s3-inventory`'s malformed `--endpoint-url`, are refused before
    any row is read, and a local source that is not there is named alike by every kind.
- `swath show` gives the time of an imported listing (`--listed-at`).
- A third image, `ghcr.io/varveio/swath-import`: `swath` with the DuckDB command line and the extensions `swath import`
  loads, so every kind works in it. It is about 300 MB larger uncompressed than `ghcr.io/varveio/swath`, which is
  unchanged and has no DuckDB. Its licenses are in `/licenses/DUCKDB_NOTICES`.
- `SWATH_DUCKDB_EXTENSION_DIR` names the directory `swath import` has `duckdb` load its extensions from, in place of the
  one in the home directory.
- `listing.Entry.SubtreeEntries` and `listing.Entry.Self` (experimental): a page of an inventory gives each child prefix
  or directory the count of entries listed under it, nil where the page's own reads did not establish it, and each child
  prefix the object at exactly its key. Neither costs a read.
- `listing.PageRequest.OmitValues` (experimental): a page of keys and kinds alone, which reads no value of an
  inventory's objects.
- `listing.PageRequest.After` (experimental): a page of an inventory that starts after a child's key, for a caller that
  cannot keep a token. A live source refuses it.

### Changed

- The `endpoint_url` of the shared-configuration profile in use (`--s3-profile`, `AWS_PROFILE`, else `default`), or of its
  `services` section, is the S3 source's endpoint when no flag or endpoint variable gives one, as in the AWS CLI. **Such a
  profile listed Amazon S3 before.** `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true` ignores the profile's endpoint and the
  endpoint variables. So does the profile's `ignore_configured_endpoint_urls` when that variable is not set.
- **A date is its day in UTC.** `--modified-since 2026-01-01` starts at 00:00 UTC, whatever `TZ` is; it started at local
  midnight. `--modified-until 2026-01-01` includes that whole day in UTC; it ended at the day's first instant, in local
  time. A time of day without a zone (`2026-01-01T12:00:00`) is refused with the time to type; it was read as local time.
  `now`, `now-7d` and a minute as `2026-01-01 12:00 UTC` are accepted beside `7d`, and count from the instant the run
  starts; `7d` counted from the second it started in. A run in progress keeps the bounds it recorded.
- One grammar for sizes, durations and times, on every option of every command
  ([sizes](docs/commands/swath.md#sizes-and-durations), [times](docs/commands/swath.md#times)). Sizes take `P` and `E`
  units, and a fraction of a byte (`1.1K`) is cut to whole bytes, or rounded up for `--min-size`, where it was refused.
  The parts of a duration may have a space between them (`1h 30m`). A refusal shows values that are accepted.
- Refused now, and read before: a size, duration or time with a space or a line break around it, or more than one space
  before a unit; a number that starts or ends with its point (`.5G`, `5.G`, `.5h`); a duration with a sign (`+5m`), of
  zero with a unit (`0s`) or of less than a nanosecond (`--max-duration 0.4ns` set no limit), where a bare `0` still
  turns off `--max-duration`, `--stall-timeout`, `--spill-wait-timeout` and `--part-interval`; `0` for
  `--request-timeout`, `--progress-interval` and a time; for `--modified-since` and `--modified-until`, `ms`, `us` and
  `ns`, a space for the `T` of a time with seconds, an offset past `+23:59`, more than nine digits of a second and the year
  0000. A run that an earlier version recorded with any of these values resumes with them, as that version read them.
- `swath import` takes the options of `swath list` under the same names, with the same help and meaning. `s3-inventory` and
  `gcs-inventory` read a report in a bucket with every connection option of a listing (`--ca-bundle`, `--no-verify-ssl`,
  `--anonymous`, `--endpoint-url`, and the store's own). The options of BigQuery are `--bigquery-billing-project` and
  `--bigquery-endpoint-url`. `--output-*` names the destination's credentials and endpoint for every kind.
- `--no-s3-fips` and `--no-s3-dualstack` turn off what `AWS_USE_FIPS_ENDPOINT` and `AWS_USE_DUALSTACK_ENDPOINT` turned on.
  An option of a store that is set to false (`--s3-fips=false`) is accepted with a local report, as `report.Validate` has it.
- `--work-dir` is where a run's working files go, on `swath list` and `swath import` alike.
  It, `--report`, `--seed-from` and every other option that takes a file refuse a URL, and a URL typed without its two
  slashes (`s3:/b/p`, `s3:b/p`, `https:/…`), as SOURCE and `-o` do. `./` before such a name gives the local path.
  `--output-endpoint-url` takes only an `http` or `https` URL.
- The address of a bucket is read one way by `swath list` and `swath import`. A port, credentials or a character no bucket
  name has is refused before any request, with the address hidden where it may hold a secret; `swath list s3://b:9/x` asked
  a store for a bucket of that name. `s3://TENANT:BUCKET`, a bucket of a Ceph RGW's tenant, needs `--endpoint-url` or a
  configured endpoint, and [the names Ceph allows](docs/sources/s3.md#tenants): any other `s3://NAME:SECRET` is refused with
  the secret hidden. `swath import` takes `S3://` and `GS://` and a bucket with uppercase letters.
- `swath list` refuses the query of a signed URL in an address (`s3://b/p?X-Amz-Signature=…`, or after `#`, or
  percent-encoded), which it took for part of the prefix, sent to the store and recorded. Any other `?` or `#` is still a
  character of the prefix; an import, which reads one object, still refuses both. `refresh` refuses such a prefix too, as
  the manifest records it.
- **Finish interrupted runs with the version that started them before you upgrade.** This version resumes a run 0.6.0 left,
  with these exceptions, on every platform:
  - a run that was killed (SIGKILL, power loss) while it committed a part can be refused with `the journal's last record is
    damaged or torn`, although the source has not changed: the resume must write that part again byte for byte, and this
    version's parts differ in bytes from 0.6.0's. No data is lost, and 0.6.0 can still finish the run;
  - a run whose recorded address is refused now: a signed URL's query, a port or credentials;
  - a run recorded with an option its source does not take (below), or with an `--include` that holds `U+FFFD` (above).
- A `swath import listing --partial` that commits exits 3, class `incomplete`, as a partial listing does. The error of
  `command.Import`, `List` and `Resume` then matches the new `command.ErrIncomplete` (experimental).
- `source.Options` (experimental) groups what one provider alone reads: `Region`, `PathStyle`, `Profile`, S3's
  `CredentialsFile` and `S3Compat` are now `S3.Region`, `S3.PathStyle`, `S3.Profile`, `S3.CredentialsFile` and
  `S3.Compat`; GCS's `CredentialsFile` and `UserProject` are in `GCS`; `AzureRefuseHNS` is `Azure.RefuseHNS`. A value can no
  longer be compared with `==` or be a map's key, as `HDFS.NameNodes` is a slice.
- `command.ListOptions` (experimental) no longer has the fields `Connection` replaces: `Anonymous`, `EndpointURL`
  (`Endpoint`), `CABundle`, `RequestRate`, `AzureAssumeFlat`, `AzureRefuseHNS`, `GCSCredentialsFile`,
  `GCSBillingProject` (`GCS.UserProject`), `S3Region`, `S3Profile`, `S3RequesterPays`, `S3PathStyle`, `S3FIPS`,
  `S3DualStack` and `S3Compat`. A `Connection` with an S3 endpoint sets `S3.PathStyle` itself: it is not on by default.
- An option that Vercel Blob or a local source does not take is refused as an option of other sources, as it already was
  elsewhere: `--anonymous`, `--endpoint-url`, `--all-versions`, `--seed-from` and the key-range options of `swath diag` for
  `vercel://`, and `--seed-from` for a local source. The exit code is still 2, but the class in the report is `usage`
  (it was `refused`), with no cause, and the message names the sources that take the option. Its value no longer matters:
  `--anonymous=false`, `--no-anonymous` and `--endpoint-url=` for `vercel://`, and `--seed-from=` for a local source, were
  let through. An interrupted run recorded with one of them cannot be resumed by this version: finish it with the one that
  started it, or start over with `--overwrite`. A resume refused for such an option leaves the run's `error.json` as it was.
- parquet-go moves from 0.33.0 to 0.34.1, so parts are not byte for byte those 0.6.0 wrote for the same rows. The rows are
  the same. SeekParquet, which reads saved datasets, moves from 0.5.0 to a commit of its main branch (3913263): it plans a
  count of many key ranges and verifies a dataset with less work. The other Go dependencies move to current versions.
- `swath-replay` fails the request in which reading its fixture fails (500 `InternalError`), also when the error does not
  recur. A failed read-ahead was dropped before, and the bytes read again.
- A page of an inventory fails with `ErrInvalidPage` where the object at exactly a child prefix's key (`a/`) has an
  invalid value: it is now returned as the child's `Self`. `PageRequest.OmitValues` reads no value and still succeeds.
- A page token of an inventory whose cursor lies below a child of the level is refused with `ErrInvalidToken`. No page of
  that level issues one.

### Fixed

`swath import` is new in this version. Where an entry says what it did before, that was in a build from `main`.

- `swath du --from-dataset` refuses `--min-size`, `--max-size`, `--modified-since` and `--modified-until` (exit 2) on a dataset
  that records no sizes or times: one listed with `--metadata names`, in the live command's words, or an import of a
  listing without them. A size filter there answered `0` objects, `size_missing` 0, exit 0, and a time filter kept
  everything. Where only some objects lack a size, a size filter now counts them, in `objects` and in `size_missing`, and
  the size is shown as a lower bound; they were left out and `size_missing` said 0. A live listing keeps such an entry too:
  a local one whose file system gives no size under `--metadata statx`.
- `--report`, a text `-o` (`NAME.tsv`, `NAME.jsonl`) and `--trace` refuse a file that the same command reads (exit 2, before
  any request): one that `--s3-credentials-file`, `--gcs-credentials-file`, `--seed-from`, `--ca-bundle` or another file
  option names, or a SOURCE that is a file. `--seed-from seed.txt --report seed.txt` replaced the seed with the report, and
  `swath list one.tsv -o one.tsv` its source with the rows, and both exited 0. Another spelling, a symbolic link and a hard
  link are the same file. Two outputs that are one file through a symbolic link are refused too, as they were under one
  name.
- A listing into a dataset, or an import, whose object sizes sum to 2^63 bytes or more fails, `the files hold more than
  9223372036854775807 bytes` (exit 1, cause `object_bytes_limit`, not resumable), and commits no dataset. The sum wrapped
  around: two entries of 2^63-1 bytes made a complete dataset of `-2 B`. `swath import hdfs-fsimage` refused such an image
  already, and still does, as a malformed image without that cause. The total of `swath du` and of a listing to text is not
  checked yet, and still wraps around.
- An address typed without its scheme's colon (`s3//bkt/p`, `s3//NAME:SECRET/path`) is refused, and what follows the slashes is
  `[redacted]`. So is `NAME:SECRET@` in an address typed without its `scheme://`: at the start (`KEY:SECRET@bkt`,
  `me@example.org:SECRET@bkt`, `KEY:SECRET@s3://bkt`), after two slashes (`//KEY:SECRET@bkt`) or after a scheme and one
  (`s3/KEY:SECRET@bkt`). Both were read as local paths, printed and written to `--report`, or were the name of the `-o` directory
  made. A local path of either form needs `./` before it (`./s3//bkt/p`), or its full path; one that starts with two
  slashes needs its full path. Other mistyped addresses (`NAME:SECRET/path`, `SECRET@bkt`, `minio/KEY:SECRET@bkt`) are
  still read, and shown, as local paths.
- `swath resume DIR -v` shows an address given for DIR redacted also where it warns that the outcome is not recorded.
- A secret typed in an address (the signature of a signed URL, or user information) is `[redacted]` in every message and
  record, also where the address is refused and where it is percent-encoded: `swath show`, an address typed without its two
  slashes (`s3:/b?X-Amz-Signature=…`), `-o`, and every option that takes a file, a directory or a URL. A local file's name
  is not an address: text in it that looks like a signed query can be shown and recorded as typed.
- `--min-size` and `--max-size` read a unit written with the Kelvin sign (U+212A) as `K`; it is refused.
- A partial HDFS listing names up to five directories the user may not list, with the cause, and the report has them in
  `source.stats.error_samples`. `swath show -v` names the first places a dataset's listing could not read, of any source.
- `swath show` says that a listing still runs. It called it interrupted and said to resume it.
- A listing of a bucket in another region that saved nothing removes its files, so the command with the right
  `--s3-region` runs on the same `-o`. It was refused for the interrupted run there.
- `swath resume DIR --report FILE` exits 1 where it would exit 0 and could not replace an existing FILE
  (`report_unwritten`): the file there may be an earlier attempt's report.
- `swath import listing DIR` passes over a dataset below DIR, such as an earlier import's, and names it as left out. It
  refused DIR for the dataset's own files.
- `objfile/azblob`: the error of a read, and each error that `WriteOptions.Retried` is told of, is redacted as a write's
  error is, with `objfile.RedactError`: it held the request URL's query, where a shared access signature goes. `Retried`
  no longer shows a multipart upload's id (`objfile/s3`) or a block's (`objfile/azblob`), also where the store's answer
  quotes it back.
- Parquet parts are byte-identical on every platform for one build. On amd64 with AVX2, parquet-go encoded some
  repeated values in dictionary columns differently from other machines; v0.34.1 fixes that. The rows were and are the
  same.
- `swath resume DIR --report FILE` after an interrupted listing of a local directory no longer replaces a file of that
  directory: it is refused (exit 2), as for a finished one. `.swath/progress.json` now names what the run lists
  (`source`, `source_resolved`), from before the listing starts. Where a resume cannot tell what the run listed (a text
  output, or a run an earlier version left), it leaves an existing FILE as it is, without a report, and warns
  (`report_unwritten`); it still writes a new one (#810).
- An S3 listing sends its `prefix` parameter also when it is empty, for current objects and versions alike. A bucket
  whose policy allows listing by a condition on `s3:prefix` refuses a request without the parameter, so listing such a
  bucket from its root failed with `AccessDenied` although the caller was allowed to.
- `objfile/remote.Open` and `OpenWith` read an `s3://` dataset with `AWS_CA_BUNDLE` or the profile's `ca_bundle` set, signed
  or anonymous. Every such open failed with `unable to add custom RootCAs HTTPClient`. The bundle is trusted instead of the
  system's certificates, as in the AWS SDK and as `OpenDestination` does.
- A listing ends when a store's answers to one request do not parse, as when a proxy sends its error page with a 200: once
  that page has spent its 9 attempts five times (about a minute), with exit 1, cause `parse` and the parse error.
  A listing of S3, GCS or Azure Blob asked again until `--stall-timeout` ended it as `stuck` (exit 75), or for as long as
  other requests progressed; one of Vercel Blob ended after the first 9 attempts. `swath resume` continues such a dataset
  run where the listing can resume. A library walk with `listing.WalkRequest.RequeueExhausted` ends with
  `listing.ErrUnavailable`. A store that is busy or cannot be reached is still waited for.
- On Linux, a listing of a file system that gives no entry types stops as soon as it is cancelled in a large directory.
  It went on to stat every entry of the directory first.
- The text of a GCS or Azure Blob error no longer shows the page token or marker the request continued from: not in the
  request's query, which a 400 shows as the request log does, not where the service's message repeats it, and not in the
  URL of a request that got no answer. The request log now shows Azure's `startFrom`.
- A library walk or page of an Azure Blob source fails as unavailable by default when the listing probe that establishes
  the namespace spends its retries. It asked again until its context ended, as a walk with
  `listing.WalkRequest.RequeueExhausted` still does.
- A refresh (`refresh.Prepare`) of an Azure Blob prefix that holds `?sig=`, `?sv=` or another shared access signature
  parameter's name lists exactly that prefix. It read the text from the `?` on as a signature: `?sig=` cut the prefix
  short and `?sv=` without a signature failed the refresh.
- When `--s3-bearer-token-command` fails, the error and the run report give its exit status only. They quoted its stderr,
  which holds the token where a shell traces its commands. Run the command yourself to see its message.
- `--overwrite` (`swath list` and `swath import`) refuses a dataset of another schema (exit 2) and names both schemas. It
  replaced one: a listing of a local tree gave way to an import of a bucket's inventory, or to a listing of a bucket.
- `swath import s3-inventory --all-versions` leaves a delete marker's `etag`, `storage_class` and `checksum_algorithm` null,
  as its `size` was and as the schema says. They had what the report gives.
- `swath import s3-inventory` and `gcs-inventory` refuse a local report at a path with `*`, `?` or `[` where `duckdb` is to
  read it (to sort, or an ORC report). `duckdb` takes such a path as a pattern: beside `report1/`, the files of `report[1]/`
  were not the ones imported.
- `swath import s3-inventory` sorts a CSV report by range also when only some of its files are gzipped. `duckdb` was told that
  all of them were as the first one is, and the import failed. Reading them in order already took each as it is.
- `swath import` refuses a `--report` that names a local file the import reads (exit 2), also one that SOURCE does not hold:
  a file of the report beside its manifest, in `data/` next to it or behind a symbolic link, or the
  `--hdfs-version-file`. The JSON report replaced that file, whether the import succeeded or not.
- `swath import` sorts at most 4 GiB of rows in memory where files are out of order, beside the limit of 5 million rows: with
  long keys those could take several GiB more. Past it `--mode auto` sorts by range with `duckdb`, and `stream` fails.
- `swath import s3-inventory` and `gcs-inventory` refuse a Parquet or ORC report with a column of the wrong type also when
  they sort by range with `--seed-from` and no entry is left to import. An `is_latest` of integers, all 0, was read as
  no entry being the latest, and the import succeeded with an empty dataset. Nor does a range sort cast a boolean `size`
  in one ORC file of a report to the integers of another. The error now names the report's file, where it named a
  temporary one.
- `swath import s3-inventory` reads a Parquet file that holds the `e_tag` its manifest names and an `etag` beside it. Of
  columns that could be one field it takes the one the manifest names, as sorting by range already did; reading the files
  in order refused the import.
- `swath import s3-inventory` checks a local report's data files against the size and MD5 their manifest gives, as it does
  those of an `s3://` report, and fails on one that differs. It imported a shortened file, or another one, as `complete`.
- `swath import listing DIR` refuses a directory with a `.parquet` file in a subdirectory, which it does not read, and names
  what else it leaves out in a warning (`source_files_skipped`) and in the `--report` file (`skipped`), a subdirectory such
  as `_delta_log` or `.cache` included. It passed over both without a word and said `complete`.
- `swath import` refuses an `-o` that means a text file or stdout to `swath list`, or that it refuses (`out.tsv`, `-`,
  `x.parquet`), exit 2. It made a directory of that name. One that ends in `/` is a directory's.
- The corrected command runs on the same local `-o` after an import that failed. It was refused as not empty, and
  `swath show` took what was left for a killed listing. What a killed import leaves still takes `--overwrite`, as the
  refusal now says, and `swath show` says that it is an import's and how to start it over, or that the import still runs.
- The fish completion describes a flag of `swath import` as that command's help does. It had `swath list`'s words, so `-o`
  offered a `.tsv` file and stdout.
- Amazon's keys (`AKIA…`, `ASIA…`) are refused at a Backblaze B2 or Cloudflare R2 host name, before a request carries their
  ID there. An environment set up for AWS sent it.
- On Linux without a route to the name server, a bucket command stops as `unreachable` after 30 seconds, as documented.
  It asked again until `--stall-timeout` (10 minutes).
- An endpoint URL with a port and no host name (`https://:9000`) is refused as a bad `--endpoint-url`, before any request.
- A listing no longer fails when the store lets it list the bucket and denies one folder in it, as an S3 bucket policy
  can. At its start a run asks for a few folders ahead of time, to share out the work; a denied one ended the run
  with `access_denied`. It is now skipped there (`seed.refused_folders`), and its keys are listed with the rest of
  the bucket's. On S3, a denied folder that holds the listing's last keys still ends the run with `access_denied`:
  confirming that the listing ended there takes a request inside it.
- The hint after a large live `swath du` repeats the source's flags (its endpoint, profile and the rest) and the filters
  in the `swath list` it suggests. Without them that command could list another store, or other keys.
- On DigitalOcean Spaces, `--all-versions` no longer stops with an invalid page where a folder level of more than 1,000
  entries has names holding `+` or `%`. Spaces sends the version marker `null` for a folder, where S3 sends none.
- An aborted multipart upload whose parts a store then reports as `NoSuchKey` (DigitalOcean Spaces), not `NoSuchUpload`,
  counts as gone. The upload's error used to add that the abort was not confirmed.
- On Backblaze B2, `--s3-listing tree` and a library page (`source.Source.Page`) go on past a page that ends on a key of
  1,024 bytes, as key-range listings, the default there, already did. They stopped with B2's 400 `InvalidRequest`. Where
  one page does not reach past the key, as in a small library page, each stops with an invalid page.
- Another `--s3-compat` on a Backblaze B2 endpoint, and `b2` on a Tigris one, are refused. `--s3-compat s3` on B2 could write
  a key's versions out of order.
- An `--all-versions` page that is cut short and whose version marker is `null`, though its last version has another id, is
  refused as an invalid page. Following the marker could skip versions of that key.
- A redirect from a store's regional `--endpoint-url` to another region (301 `PermanentRedirect`, as Wasabi answers) now
  says to give that region's `--endpoint-url`. The message named only `--s3-region`, which cannot help there.
- `swath-s3check`'s `token-resume` plants keys holding `%`, `+` and a space, so that a store that encodes or decodes a
  continuation token wrongly is caught even when it carries control characters. A receipt of an earlier build did not
  cover them.
- A text file (`-o NAME.tsv`, `.jsonl`, compressed or not) is no longer installed when the run's row counts do not
  reconcile, or when the run is stopped during the file's final write or its sync. The file used to replace the destination
  first, and the run then failed with an invariant error, or reported `written` with no error after the stop.
  Either now leaves the destination as it was, and the run fails with the mismatch or the stop's cause.
- An Azure Blob read or write through `objfile/remote`, an `az://` dataset destination's included, that is redirected
  now fails with the redirect's status, as on S3 and GCS. It used to follow the redirect and read from, or write to,
  whatever host it named.
- `output.text.output_wait_ns` in the run report counts the flush after each batch of compressed text to stdout. Behind a slow
  reader that is most of the wait, and only `sink_wait_ns` showed it: with parallel zstd jobs `output_wait_ns` was near zero.

## 0.6.0

### Added
- `listing.WalkRequest.ConcurrentEmit` (experimental) lets an inventory's parallel walk call `emit` from its scanning workers,
  several at a time, so a caller can work on each batch in place instead of copying it out on one goroutine. Each
  batch is still valid only until its call returns, and batches still come in no order. After a call returns an
  error the walk stops calling `emit`, though calls already under way, or starting at that moment, still run, and
  `Walk` returns the first error unchanged. A panic in `emit` is on a goroutine of the walk, where the caller cannot recover it. A live source and
  a walk of one worker ignore it.
- `listing.SummaryOptions.OmitNewest` (experimental) leaves every `Newest` nil, and an inventory's `Summarize`
  counts a target's entries without reading `LastModified`, one column fewer, so a fault in that column goes
  unseen; a target's own entry (`Self`) is still read whole.
- `listing.SummaryOptions.CountFolderMarkers` (experimental) fills `listing.Totals.FolderMarkers`, in a target's
  totals and in its groups: how many of the counted entries are folder markers, the empty objects that object-store
  tools write to make a folder appear, whose key ends in `/` and whose size is 0 (an entry with no size is none). A
  target's own entry is among them when it is one, as it is among its entries. A local inventory's keys that end in
  `/` are directories, so its count is 0. An object inventory's `Summarize` then decodes the keys under its subtree
  targets as values, also where earlier reads checked their order and it would read none, so the option is off by
  default.
- `view.Inventory.Scan` (package `reader/view`, experimental) returns the next entries at or under a prefix of an
  inventory, flat and in the dataset's key order (unsigned byte order of the raw keys), for a caller that pages
  through every entry under a prefix without keeping state: `listing.ScanRequest` takes the prefix, `After` (the key
  to start after; a page's `Next` continues the scan) and `Limit`; `AfterSubtree` starts past every key that begins
  with `After`, to skip a directory or prefix and everything under it. Each page is one seek to its start and
  `Limit` rows and one more, however far into the prefix it starts. `listing.ScanPage` carries the entries, the
  caller's to keep, `Next`, empty on the last page, the places a walk of the prefix would hand on as `Unread` on that
  last page, and the page's `Evidence`. Scope, missing local directories and errors are answered as `Page` answers
  them; an `After` that does not begin with the prefix is `ErrInvalidRequest`. `Walk` and `Page` are unchanged.

### Changed

- Reads through SeekParquet `go/v0.5.0`: a key page's rows are scanned together, a value takes 8 bytes instead
  of 24 once decoded, and a fold whose keys earlier reads of the open inventory checked decodes no key page, so
  a repeated `Summarize` of an open inventory reads its values alone.
- Built with Go 1.27.5 and `golang.org/x/net` 0.64.0, which fix GO-2026-7037, GO-2026-7038, GO-2026-7039,
  GO-2026-7049, GO-2026-7051 and GO-2026-7052 (excessive allocation or CPU in `net/http` media type, multipart
  and IDNA handling).
- An inventory's `Summarize` counts a row in the group of the row before it without comparing storage-class names
  when the two rows hold the same class bytes, and places a size among a few bounds by counting them.

### Fixed

- A walk of an inventory (package `reader/view`) kept one copy of each storage class it met, for the whole walk: a
  dataset whose every row has another class, as one from an untrusted writer may, grew it by a string a row. It now
  keeps the first 64 of at most 64 bytes each.
- A resume no longer refuses a run whose journal ends in zeros. A file system that grows a file before its data
  reaches the disk (ext4 `data=writeback`, XFS) leaves a crashed append as zeros past the last whole frame, which
  the journal read as a frame of length 0 with a bad checksum and data after it: `ErrCorrupt`, and the resume
  refused. No frame has a zero length and checksum, so zeros from a frame's start to the end of the file are now a
  torn tail, cut on reopen, as many as one append writes (the frame limit and its 8-byte header at most). More
  zeros than that, or a nonzero byte after them, is still `ErrCorrupt`. A journal or allocation log whose append
  failed (a torn write, a failed sync) refuses every later append, wrapping the first error, so its torn bytes stay
  the tail a resume reads past rather than become damage with a frame after it (#846).
- The end check of an S3 listing no longer asks without end when the keys at a scope's end are deleted as fast as
  it asks about them, waiting up to the requeue backoff between. A witness found gone at the last try is still
  replaced and asked about once more; a replacement found gone too is not chased, and the chain lists on after the
  claim, as when keys follow (`end_check.raced_gone_followed`) (#846).
- An S3 listing answer whose elements, of those the scanner skips, nest more than 256 deep is a syntax error
  (`objhttp.ErrSyntax`), retried as another unparsable page is. The scanner descended once per nested element, so a
  body that nested without end grew the stack to a fatal stack overflow; S3's documents nest four deep (#846).
- A listing by key ranges halves a capped sample's lower child on its folders. Where a structure probe's page
  filled, a split takes the sample's furthest boundary; below it the sample is complete, yet the lower child kept
  the cap, took its own furthest boundary again and peeled one folder per split. A lower child whose pivot lies at
  or before the furthest boundary now pivots on its folders' median (`structure.lower_complete`); the upper child
  keeps the cap, and so does a lower child whose pivot lies past the sample (#846).
- An inventory's `Walk` (package `reader/view`) whose `emit` returns `seekparquet.Stop` stops. SeekParquet takes a
  callback's `Stop` for the end of its scan, so the walk went on to check the prefix and to hand `emit` its unread
  places, with one worker or several. `Walk` now does neither once `emit` has failed, and returns the error `emit`
  returned (#851).

### Release

- Release archives are named without the version, and their files sit at the archive root: `swath_OS_ARCH` holds
  `swath` and `swath-tools_OS_ARCH` holds `swath-s3check` and `swath-replay`, each beside `LICENSE`, `NOTICE` and
  its `THIRD_PARTY_NOTICES` (`.tar.gz`, or `.zip` on Windows), where 0.5.0 shipped
  `swath-0.5.0-OS-ARCH` and `swath-tools-0.5.0-OS-ARCH` archives holding a directory of that name. The release-wide
  SBOM is `swath.spdx.json`, not `swath-X.Y.Z.spdx.json`. Published releases keep their names
  ([RELEASING.md](RELEASING.md#what-the-pipeline-produces)) (#837).

## 0.5.0

### Added

- `refresh.Request.AllowUnread` (experimental) saves a refresh whose listing went on past places it could not
  read, such as folders the system refuses to open, or directories on another device it did not enter, such as
  nested mounts, instead of failing with `ErrIncompleteWalk`. The walked
  range records each place's key and reason class (`other_device` for a mount, kept out of the `unreadable` count) in `extensions.swath.refreshed_ranges[].unread`, or past
  1,000 places or the manifest's budget their count alone (`unread_truncated`, `unreadable`), and the manifest
  is of `extensions.swath.version` 2, which readers of version 1 alone refuse; a manifest with no partial range
  stays at version 1. `reader` reads both versions (`Metadata.Version`, `RefreshedRange.Unread`,
  `UnreadTruncated`, `Unreadable`, `Partial`, `Unread.Covers`). The inventory view proves nothing at or under a
  recorded place: a lookup there is unknown with the place's class, a walk hands the places on as `Unread`, and
  `view.Inventory.Gaps` lists the places that bear on a key or prefix. `swath show` reads such a snapshot
  and calls it partial, and `swath du --from-dataset` of it says partial and exits 3. `Request.AllowOtherDevice` records off-device directories alone, refusing any
  unread place before installing anything. `Gaps.UnlocatedOtherDevice` marks a truncated range whose `unreadable`
  is 0 (only mounts), or such a listing's own truncated places outside every refreshed range, which `Gaps.Unlocated`
  leaves out. A place the reader would refuse is recorded as its range's count alone. Without either option a refresh is refused as before; an
  unreadable entry not located and a missing symlink target are refused either way
  ([partial refreshed ranges](docs/format/swath-metadata.md#partial-refreshed-ranges)).

- A listing written to a dataset records where it could not read beside its count: `coverage.unread`, a key-ordered
  list of places in the form of a refreshed range's (`other_device` for a nested mount the listing did not enter),
  or past 1,000 places, a byte budget, a place not located or one the reader would refuse (the root's own),
  `unread_truncated`, and `unread_recorded: true` (`Coverage.UnreadRecorded`), none included; `Located` requires it, so
  an older listing kept to one filesystem, which recorded no nested mount, reads its keys as `Gaps.UnlocatedOtherDevice`.
  A version 1 manifest carries it: a
  reader that ignores it keeps the count unlocated. `reader.Coverage` reads it (`Unread`, `UnreadTruncated`,
  `Located`, which also requires no filter but `one_file_system` and no exclusion but the listing's own output,
  `own_output_exclusions`), and the inventory view proves the rest of the listing's scope: a key outside every place is absent as
  in a complete listing, one at or under a place unknown with its class, `Gaps` names the places and its `Unlocated`
  is false; `Gaps.Excluded` names the exclusions bearing on a question, which stay unproven and are not counted as
  unreadable. A later refresh proves its own keys under a place and carries the list unchanged; older listings, and
  listings past the bound, read as before ([coverage](docs/format/swath-metadata.md#coverage)).

- `refresh.Prepare` admits a prefix that holds the listing's own output directory (`own_output_exclusions`),
  which it refused as an exclusion it would restate. The read leaves the directory out as the listing did, by its
  key; the walked range is recorded as the ranges around it, so its keys stay unproven, keep whatever rows the
  snapshot had and stay in `Gaps.Excluded`. A row handed on there, at its name with or without `/`, is
  `ErrIncompleteWalk`; a prefix at or under it, a base whose refreshed ranges hold its keys, and any other exclusion
  a refresh would restate are `ErrIncompatibleDataset`. Such a read's `Result.Summary` is not `Complete` and its
  `Evidence.Unlocated` is nil; `Result.LeftOut` names the directories and `Result.CompleteButLeftOut` says whether
  every other entry was read (experimental). A count alone split around the directory keeps only a known 0 on each
  piece.

- A macOS walk of `/` warns once when it opens `System/Volumes/Data/`: firmlinks reach the Data volume
  twice, so `swath du` counts it twice. The warning names the cause and the commands to size each volume,
  and the report records `firmlinks_counted_twice`. Excluding Data or stopping at it with `-x` does not warn (#676).

- Package `github.com/varveio/swath/source/vercel` (experimental): `vercel.Open(ctx, "store_ID", opts)` opens a
  Vercel Blob store as a live `Source`, and `source.Open` takes `vercel://store_ID` once the package (or
  `source/all`) is linked; the token is `Options.Token` or `BLOB_READ_WRITE_TOKEN`. A page sorts a level that
  one answer of 1,000 entries holds and refuses a longer level that Vercel lists out of byte order
  (`listing.ErrUnsupported`); a lookup lists the folded level with the key as the prefix for a blob of exactly
  that pathname; a walk is the command's folder walk. `refresh.Prepare` refreshes a prefix of a saved Vercel
  Blob listing through it. Checked against a fake of the list API, not yet a live store
  ([library](docs/library.md#vercel-blob)).
- A listing of a directory a program holds open records the directory's own device and allocation, read from the
  held handle when the listing ends, in the manifest's optional `root_directory` member, and `reader.Metadata`
  returns them (`RootDirectory`: `Dev`, `AllocatedBytes`, each nil when unknown). The dataset has no row for its
  root, so a program can add the root's own blocks to the `allocated_bytes` sum of a saved listing without
  reading the directory again. A listing by path, a remote listing and an older manifest have no member; every
  other manifest byte is unchanged ([dataset](docs/dataset.md)).
- Package `github.com/varveio/swath/refresh` (experimental): `Prepare` lists one directory of a saved local
  listing, or one key prefix of a saved S3, GCS or Azure Blob listing, again, through one call for every source,
  and writes a new snapshot of the listing with those rows replaced, every column as the listing holds it: parts
  and a manifest under the listing's directory, each named by its bytes. A refresh is a listing of the prefix: it
  lists as `swath list` does, in parallel, by the engine the command uses for the store (Cloudflare R2 folder by
  folder, an Azure hierarchical namespace directory by directory), orders the rows within `Request.SortBuffer`,
  spilling past it, and cuts parts by size, so a prefix has no size limit. It writes only a listing that proves
  the prefix's content, and refuses a saved listing in which a key the refresh did not find need not be gone. The
  new manifest records the refreshed key ranges, each dated by its read (`refreshed_ranges`), which
  `Result.Replaced` returns, and the digest of `manifest.json` (`initial_manifest_sha256`). `refresh.Current`
  reads the dataset's `CURRENT` snapshot pointer (64 lowercase hex digits and `\n`, SeekParquet SNAPSHOT-2), and
  `refresh.SetCurrent(ctx, ds, manifestSHA256, expectedCurrent)` atomically installs or updates `CURRENT` under
  `.swath/lock` with a compare-and-swap precondition (`refresh.ErrCurrentChanged` on mismatch; rolling back to
  `manifest.json` durably installs its bytes at `manifests/<sha256>.json` first; it checks the presence and size of
  every part the target names but syncs only the patch parts new to it, since those `expectedCurrent` names were
  synced when `CURRENT` was set to it), and `refresh.ClearCurrent(ctx, ds, expectedCurrent)` removes `CURRENT` when
  it names `expectedCurrent` or is malformed. `refresh.Prune` removes the snapshots a program no longer keeps and
  what only they named, always keeping `manifest.json`, `CURRENT` and the snapshot `CURRENT` names, and cleaning
  leftover `.CURRENT.*.tmp` files; when `CURRENT` is absent and `keep` is empty, it leaves the listing as first
  written. All of them run on Linux, macOS and Windows, for every source a listing lists there
  ([library guide](docs/library.md#refresh-part-of-a-saved-listing)).
- Dataset snapshots and `CURRENT` pointer: `reader.Open`, `reader.OpenDir`, `view.OpenDir`, `swath show` and
  `swath du --from-dataset` follow `CURRENT` when present (opening `manifests/<sha256>.json` verified against its
  digest, or `manifest.json` when `CURRENT` does not exist; refusing a malformed `CURRENT`, missing snapshot or
  mismatched digest without falling back to `manifest.json`). `swath list --overwrite` removes `CURRENT`,
  `manifests/` and `patches/` when replacing a dataset. `reader.OpenSnapshot` and `reader.OpenDirSnapshot` open a
  dataset at the snapshot whose manifest has a given SHA-256: `manifest.json` (read explicitly, without following
  `CURRENT`), or `manifests/<sha256>.json` verified against its name and `manifest.json`. `reader.Metadata`
  reads `refreshed_ranges` (`RefreshedRanges`, `RefreshedRange`) and `initial_manifest_sha256`
  (`InitialManifestSHA256`). In `reader/view`, an answer from a later snapshot is dated by the oldest window among
  the listing's and the refreshed ranges it reads, a question whose keys lie wholly in refreshed ranges is proven by
  them even where the listing had gaps elsewhere (its evidence narrowed to its key or prefix, `Unlocated` 0, where
  they hold every key that begins with it), and
  page tokens are bound to the dataset's `manifest.json`, so a token continues by key from one snapshot to the next.
  `OpenSnapshot` and `OpenDirSnapshot` refuse a `manifest.json` that carries `initial_manifest_sha256` or
  `refreshed_ranges`.
- `swath-s3check`, the S3 listing contract checker, in the `swath-tools` release archives beside `swath-replay`
  (no image), for those who build or run an S3-compatible store
  ([Check an S3 implementation's listing](docs/sources/s3check.md)). `swath-s3check run --endpoint URL --bucket B
  [--versions-bucket V]` writes small fixtures under a fresh prefix of a scratch bucket (and a versioned one, for
  the versions checks), sends the listing requests S3 clients rely on and a few conditional writes, judges each
  answer against AWS's documentation or AWS S3's own answers (`conforms`, `deviates` as `silent`, `stop` or
  `minor`, `differs`, `skipped`, `error`), and deletes exactly what it wrote, journaling every write so that
  `swath-s3check cleanup JOURNAL` can finish an interrupted cleanup. Before its first write it prints the buckets,
  the prefix and about how many objects and requests it will send; then a line for each check as it finishes.
  Exit status 0 when no check that ran deviated or erred, 1 when one deviates, 2 on an error of the run. `list`
  shows each check's group, basis and rule; `explain CHECK` the AWS page that states a documented one, its
  fixture, requests and what each deviation means for a client. Every run that reaches the preflight writes a
  receipt, every request and answer of the checks, scrubbed; `report RECEIPT` turns it into a Markdown report for
  the store's provider, with the evidence for each finding and how to reproduce it. `--expect FILE` compares a
  run with a file of the checks a store is known not to conform to (exit 1 on any change), `expect RECEIPT`
  prints that file from a run, and `--junit FILE` writes a JUnit report; `fixture plant | judge | export` checks
  a store in phases, or one that cannot be written, such as `swath-replay`. What it found on R2, Tigris, MinIO,
  Ceph RGW, LocalStack, SeaweedFS, versitygw, Garage, moto and s3proxy is on
  [S3-compatible stores: what was checked](docs/sources/s3-compatible.md).
- Release archives for Windows on ARM (`swath-X.Y.Z-windows-arm64.zip`), built as the other targets are and run
  through the acceptance suite on a Windows ARM runner.
- `--azure-refuse-hns` (`command.ListOptions.AzureRefuseHNS`, and `source.Options.AzureRefuseHNS` for a live walk)
  refuses an Azure account with a hierarchical namespace, or one whose namespace cannot be established, as unsupported
  before any listing request, in 0.5.0-rc.1's words ("only flat accounts are listed"), instead of listing it
  directory by directory. `listing.WalkRequest.RequeueExhausted` asks a live walk's page whose client retries are
  spent again until the walk's context ends, as 0.5.0-rc.1 did, instead of ending the walk with `ErrUnavailable`
  (#716), for a caller whose context has a deadline. Neither default changes.
- On Windows, `--metadata links` reads each entry's link count (`nlink`) and gives `dev` the volume's serial
  number, so `swath du` counts a hard-linked file once, as on Linux and macOS, and says so (`links_once`), and a
  dataset records the tier (`collected.metadata`: `links`). It opens each entry through a handle for its
  attributes, never following a link or junction, which also makes every name's length and space on disk
  current; it costs an open per entry, which the default `stat` tier does not make. An entry it cannot open or
  read (denied, or pending deletion), or that another file has replaced since the directory was read, is left out
  and unreadable, so `swath list` exits 3, as an entry whose stat fails on Linux and macOS; one that is gone has
  vanished. Owner (`uid`) stays null. At that tier the run report's
  `entry_handles` counts the handles opened, by kind and failure (#364).
- Package `github.com/varveio/swath/reader/du/tree` (experimental) draws the view `swath du` shows on a terminal,
  for a program that embeds Swath: `Select` chooses the rows from the totals the program holds (a `Tree` of
  prefixes and objects, live or from an inventory) by the command's own rules, and `Render` writes them for a
  width, with color or without, and with columns of the program's own (a heading, an alignment and one formatted
  cell per row, a `(N more)` row's included or blank), dropping columns in a stated order on a narrow terminal.
  `Cells`, `Clip`, `Size`, `Count` and `Grouped` are the view's measures and number forms. `swath du` now draws its
  view with the package; what it prints is unchanged. Package `reader/du/tree` requires `golang.org/x/text` for the
  package's width tables (#693).
- `command.ListOptions.Root`, a `command.HeldRoot`, lists a local directory the calling program has already opened
  (`O_DIRECTORY|O_NOFOLLOW`, or on Windows a handle that does not follow a reparse point) instead of a `Source`
  path, on Linux, macOS and Windows: every directory is opened relative to
  that descriptor, one name at a time, never following a symbolic link or leaving its device, so a directory or a
  parent replaced after the program's open is not what is listed. `HeldRoot.URI` is recorded as the manifest's
  `source.uri` and never resolved; a nonempty `HeldRoot.Prefix` starts every row key and is recorded as `scope.prefix`
  (#699).
- `command.List` (package `github.com/varveio/swath/command`, experimental) runs one `swath list` in the calling
  process from a typed `ListOptions` instead of arguments, through the code `Main` runs, and returns a `ListResult`
  (completed, canceled or failed). The error of a run that did not complete matches `ErrOutputInUse`,
  `ErrSourceNotFound`, `ErrSourceDenied`, `ErrUsage` or the context's error with `errors.Is`. A `Progress` callback
  gets the run's progress at the progress file's cadence. It sets no signal handling and no forced exit
  ([library guide](docs/library.md#run-a-listing-from-go)). The `swath` command does not change (#691).
- A dataset's manifest records the build that wrote it (`extensions.swath.written_by`: tool, version and
  revision). The member is optional: older readers ignore it and older manifests open without it.
  `swath show -v` prints it.
- The reader's `Summarize` (package `reader/view`, experimental) can split each target's totals into groups:
  `SummaryOptions.Split` asks for groups by storage class (`StorageClass`), by size band (`SizeBounds`, how many
  entries and bytes lie in each band), or both, and `TargetSummary.Groups` holds them, ordered by class then band.
  The groups recombine to the target's `Totals`. Every subtree's totals are now counted by SeekParquet's
  `FoldRows`, which checks each summed column's presence, physical type and row values. A dataset
  `Dataset.CheckSchema` would refuse can now be refused with another error class, or summed where a logical
  annotation alone was wrong, for a caller that skips that check.
- Azure Blob accounts with a hierarchical namespace (Data Lake Storage Gen2) are listed. Swath reads the
  account's namespace at the start, as before, and where it is hierarchical walks directories instead of
  key ranges: `swath list`, `swath du` and a dataset work, the rows are in byte order as on a flat account,
  and each directory is a row too (a key ending in `/`). A large directory is split and read in
  parallel. The source URL must name a directory (a prefix ending in `/`, or the container), `--include`
  narrows to matching directories, and a recursive `--exclude` skips a covered subtree without listing it.
  Not yet on such an account: `swath resume`, `--seed-from`, `--all-versions` (and snapshots or deleted
  blobs), `--sequential`, `--max-keys` and `--trace`, each refused. A flat account lists as before
  ([Azure Blob](docs/sources/azure.md)) (#702).
- `--s3-listing auto|range|tree` (S3). `tree` lists a bucket folder by folder: each folder is read whole by
  continuation tokens, checked and sorted, relying on no listing order and no start key, and the output is in
  byte order as before. `auto`, the default, lists by key ranges as before, except on Cloudflare R2 (a host
  under `r2.cloudflarestorage.com`, or `--s3-compat r2`), where it walks folders and says so: R2 does not list keys in byte
  order, and by key ranges a listing there could miss keys and exit 0 (40 folder markers in one measured run).
  `--s3-listing range` keeps the range engine on R2, with a warning. The folder walk holds a folder in memory
  (at most 64 MiB for one, 256 MiB at once; past that the run stops with `folder_limit`), takes no
  `--all-versions`, `--seed-from` or key-range option. `swath resume` continues an interrupted dataset run as
  the run that wrote its journal listed: a folder walk after its last saved key, reading again the folders
  on the path to that key, and of the folders wholly before it only those whose name may have another Unicode
  spelling (an accent, Hangul, a capital `K`, `;` or `` ` ``), whole, to check that the store has not merged a
  folder after the key into one of them (the run stops with `protocol` if it has; Amazon S3, which compares names by their
  bytes, skips the check, and a bucket named that way can cost a resume about a fresh run's listing); a run listed by key ranges (`--s3-listing range`,
  or one started before this release) by key ranges, with R2's warning. The run report's
  `diagnostics.source.stats.listing` (`range` or `tree`) and
  `listing_reason` say which listing a run used, and why
  ([Cloudflare R2](docs/sources/s3.md#cloudflare-r2)) (#707).
- Vercel Blob is a source: `vercel://store_ID[/prefix]` lists the current blobs of one store for `swath list`,
  `swath du` and a dataset (schema `swath/vercel-objects/v1`: `key`, `size`, `last_modified` from Vercel's
  upload time, and `etag`). It reads `BLOB_READ_WRITE_TOKEN`, which must be the named store's; Swath only
  lists. The store is walked folder by folder, as `--s3-listing tree` walks a bucket, with four workers by
  default and the same memory bounds. A missing, malformed or mismatched token stops the run before any request
  (exit 1, cause `auth`). A dataset run keeps a journal, and `swath resume` continues it as it continues an S3
  folder walk, after its last saved key, skipping every folder wholly before it unread. Not supported:
  `--anonymous`, `--endpoint-url`, `--storage-class`, versions, `--seed-from`, the key-range options, and Vercel
  Blob as a dataset destination. The reader gains the schema (`reader.VercelObjectsV1`, `VercelObject`,
  `DecodeVercelObject`), and `verify.py` checks such a dataset ([Vercel Blob](docs/sources/vercel.md)) (#715).
- `--s3-compat auto|s3|r2|b2` (S3) says which S3-compatible store a bucket is on, for the differences from S3
  that Swath allows for. `auto`, the default, reads the endpoint's host name (Cloudflare R2, Backblaze B2, else
  S3); `r2` and `b2` name the store behind another host name, and `s3` allows for no difference. In the library,
  `ListOptions.S3Compat` (#722).
- Backblaze B2 is listed through its S3 API (`--endpoint-url https://s3.REGION.backblazeb2.com`). Its current
  objects list as S3's do. Swath allows for three differences of B2's: a listing continues past a page that
  ends on a 1,024-byte key, where B2 refuses its own continuation token and every other client stops (a listing
  of current objects by key ranges; a versions listing or `--s3-listing tree` past such a key still stops with
  B2's error);
  `--all-versions` pages, which B2 sends with delete markers before versions and with `is_latest` repeated on
  continuation pages, are put in S3's order.
  A dataset cannot be written to B2, which has no conditional writes: an `--output-endpoint-url` under
  `backblazeb2.com` is refused before listing. `--s3-compat` does not apply to the destination, so B2 behind
  another host name is not recognized there: do not write a dataset to it
  ([S3-compatible stores](docs/sources/s3.md#s3-compatible-stores)) (#722).
- The library walks a Cloudflare R2 bucket folder by folder, as `swath list` does there: every key once, at one
  worker or many; a folder larger than the walk holds in memory is `listing.ErrUnsupported`. A page of R2 sorts a
  level that one answer holds, and is `listing.ErrUnsupported` on a longer level once it shows R2's order, where
  before it was `listing.ErrInvalidPage`. `s3.Options.Compat` (`source.Options.S3Compat`) names the store behind
  another host name, as `--s3-compat` does, for a walk, a page and a refresh
  ([library guide](docs/library.md#cloudflare-r2-and-other-s3-compatible-stores)).

### Changed

- On Windows the default (stat) metadata tier records each row's `dev`: the serial number of the volume the entry
  is stored on, the value `--metadata links` gives. It is read once per directory, through the handle the listing
  enumerates with, with no call per file. A junction, volume mount point or symbolic link has its own volume's,
  never its target's; neither tier compares it or enters such an entry, so `-x` is unchanged. `nlink` stays null
  at the stat tier, so `swath du` still counts every name of a hard-linked file there. A refresh of a listing an
  earlier version made at the stat tier fills `dev` only in the rows it restates; the others keep it null.
- A local walk that could not open a directory on its way down to one it lists, past the descriptors it keeps,
  reports the directory it could not open as the `Unread` place, not the one below it it was going to list. A
  directory above the walk's own prefix is still reported as the prefix, and a refresh refuses such a read.
- `refresh.Request.Emit` holds at most 1,024 unread places for the next batch of entries: past that, the listing
  worker that met the last one hands them to `Emit` itself, so a read that meets a great many places and lists no
  rows no longer keeps them all. Calls still never overlap, but such a batch comes from a worker rather than the
  goroutine that called `Prepare`, and an error `Emit` returns there ends the listing. A panic in `Emit`, on any
  goroutine, now ends the preparation as an error does and is returned as one, rather than unwinding the order
  stage's drainer and leaving its workers running.
- Release packaging: `swath-VERSION-OS-ARCH` archives now hold `swath` alone;
  `swath-tools-VERSION-OS-ARCH` archives hold `swath-s3check` and `swath-replay`. Each set carries its own
  third-party notices; both are checksummed, signed and attested with one release-wide SPDX SBOM.
  The two existing container images keep using their archived binaries; `swath-s3check` has no image
  ([install](docs/install.md#install-a-release)) (#646).
- A local directory that vanishes after its parent listed it, before stat or open, no longer makes the
  listing incomplete. The report's `vanished` total includes it; `vanished_dirs` counts the directories among
  them, also recorded as `coverage.vanished_dirs` in local datasets: a directory moved to where the walk
  already passed takes its subtree with it (#754). A missing walk root, and a lost drive or share on Windows,
  stay errors.
- Listing Cloudflare R2 by key ranges, with `--s3-listing range` or with `--s3-compat s3` or `b2` on an R2 host
  (which `auto` lists so), is refused (exit 2) by every command but `swath diag list` and `swath diag count`,
  which list so with the warning `range_listing_unordered`. R2 does not list keys in byte order, and
  by key ranges a model of a 40-folder bucket listed 1,200 of 1,240 keys and exited 0 at the default 64 workers,
  as a live R2 listing did. `swath resume` still continues a run listed so. `s3.Options.RangeOnR2` asks for it.
- On Windows a stat tier fills `allocated_bytes` (the space on disk) and `inode` (the file ID, where the filesystem
  has one) from the directory listing Swath already reads, with no call per file (a directory's own space on disk
  through a handle, one per directory, as the listing gives directories none), so `swath du` leads with the
  space on disk there as on Linux and macOS and takes `--allocated`. The figure can lag under a hard link's other
  names and for a file still being written ([How sizes are counted](docs/totals.md#how-sizes-are-counted)).
  Link counts are still not read on Windows, so every name of a hard-linked file counts (#568).
- The run report's `dir_opens` (local listings) no longer has `opened`, which 0.5.0-rc.1 reported: it repeated
  `dirs_read`, less the root on Linux and macOS (#662).

- On Windows, `--one-file-system` is accepted, and the dataset records the `one_file_system` filter as on Linux and
  macOS. The walk never enters a junction or a volume mount point, with or without it; no device or volume is
  compared, so a DFS link or a share the server maps to another volume is still walked. A junction or a volume mount point is now listed as kind `symlink` with its target in `link_target`,
  where it was `unknown` (#686).

- On macOS, `--one-file-system` and the live local library also check the containing volume of each
  opened directory. A scan rooted at `/` stops at APFS Data even when its stat device matches System's;
  Linux retains device-based boundaries. Ordinary `dev` and `inode` columns are unchanged (#502).

- Package `github.com/varveio/swath/command` (experimental) is public again: a Go program can build the `swath`
  command line into its own binary and run it in a child process dedicated to the call with
  `command.Exit(command.Main(...))` ([library guide](docs/library.md#run-the-command-line)).

- `swath du` on a local tree leads with the space on disk, as `du`, ncdu, gdu and dust do: the table's and the
  view's figure is `on disk`, `--sort size` orders by it, and the closing line gives it. A directory's own blocks
  count in it, as `du` counts them, so a tree's total is `du -s`'s less the source directory's own blocks
  (not with a size or time filter, which tests a directory by its own size and time).
  `-A`, `--apparent-size`, gives the lengths as before. A listing that reads no blocks (`--metadata names`), an
  object store, and a saved dataset without allocated bytes lead with the lengths.
  `--allocated` now only requires the space on disk. TSV and JSONL rows keep both figures under the same names;
  their `primary`, the order with `--sort size`, `allocated_bytes` (now with directories' blocks) and
  `allocated_bytes_missing` (now counting directories without blocks: an empty directory's is unknown at
  `--metadata names`) change. With `--metadata statx`, entries a filesystem answers without blocks count as
  missing. The run report's `totals` gains `primary_reason`, and `swath du --from-dataset -v`'s `read` event
  `primary` and `primary_reason` (#659).
- `swath du`'s table heads the newest time under a prefix `newest (ZONE)`, as the terminal view does, instead
  of `last_modified (ZONE)`. TSV and JSONL keep the field `max_last_modified`.
- `swath show` names a dataset's storage by its Parquet parts and schema; `-v` adds the SeekParquet format id.
- `swath show` on an interrupted run prints when it started, its command and the parts saved; `-v` adds the
  journal version and the identity a resume must match, without the settings that have no value (an AWS run's
  endpoint).
- A dataset of a local tree has no `cuts.txt`: `--seed-from` does not take a local source. `--overwrite`
  removes the one an earlier version wrote.
- Azure Blob: an `--include` with a literal leading prefix narrows the listing to that prefix, as on S3 and
  GCS. A prefix the source URL cannot carry beside its SAS is not narrowed, and the report says so
  (`invocation.narrowing` `provider_declined_prefix`). An Azure run with such an include that was
  interrupted under 0.4.0 must be finished with 0.4.0: `swath resume` refuses it (exit 2) (#621).
- Swath, its `reader` packages included, uses SeekParquet `go/v0.3.0` (`github.com/varveio/seekparquet/go`). A
  program that reads through `Dataset.SeekParquet()` follows its
  breaking changes: `Dataset.Page` and the named reductions (`Dataset.Aggregate`, `Dataset.AggregateRows`) are
  removed (a page is a `List` of one entry more, a count `PlanRows` and `Plan.Count`, a reduction `FoldRows`), a
  zero `FoldOptions.ValueBudgetBytes` is unlimited and a negative one refused, `Dataset.Columns` takes read
  statistics, and the repetition and time-unit constants name their type. What Swath's commands and its reader
  packages answer is unchanged, with one exception: `Dataset.CheckSchema`, and `view.OpenDir`, which runs it,
  refuse a column whose annotation SeekParquet does not recognize, which they took for an unannotated one. No Swath
  writer writes such a column.
- Azure Blob, at the start of a run: a signed credential that the Blob endpoint rejects (401, or 403
  `AuthenticationFailed`) ends the run as an authorization failure at once. `--azure-assume-flat` no longer
  lists past it, and the Data Lake endpoint is not asked. A credential that is accepted but may not read
  account information (403 `AuthorizationFailure` or `AuthorizationPermissionMismatch`) falls back as before.
- `--azure-assume-flat` no longer lists an account as flat when a listing shows it is hierarchical: where the
  namespace reads are refused, Swath asks one small listing, and if it returns a directory the account is
  walked as hierarchical (above), with what that listing does not support refused. A run of such an account
  that was interrupted under an earlier version cannot be resumed; start it again (#702).
- `--all-versions` on S3 and S3-compatible stores: a key with a second entry marked latest now stops the run
  (exit 1, cause `protocol`) instead of writing two `is_latest` rows for it. S3 marks exactly one. The run cannot
  be resumed: list again with `--overwrite`. On Backblaze B2, which marks a second one on continuation pages,
  Swath repairs the pages instead (above) (#722).

### Fixed

- Side files refuse to replace a local source or existing regular files and symbolic links inside it (exit 2).
  Profiles, traces and streamed reports also refuse regular files with multiple hard links.
  New report names, safe link replacements and non-regular streams remain allowed under the output rules.
  Resume can still overwrite source files after an interrupted local run, which records no readable source (#791).
- A dataset's part bytes (`swath show`'s storage line, the run report's prior dataset) count each file once when
  several manifest entries select row ranges of it, as SeekParquet's row-range entries do. `--seed-from` still
  refuses a manifest at draft revision 2, the revision such entries need, so it never meets one.
- The replay server counts a sliced manifest entry's row groups as those holding the rows it selects, not every
  row group of its file.
- A live walk of a local directory (`source/local`) on Linux and macOS descends from the directory it opened for
  the prefix's own entry. It opened the prefix again by its path, so a prefix renamed and replaced by another
  directory or by a symbolic link in between gave the first directory's entry and the second's contents, or an
  incomplete walk.
- A local source's `Lookup` (`source/local`) answers a key only as its directory stores it, as a listing writes it:
  where the filesystem resolves a name from another case or Unicode normalization (APFS, NTFS), the key spelled
  otherwise is absent, where it was present under the key as asked, and a page or a walk of a directory spelled
  otherwise is `listing.ErrNotFound`. On macOS the check reads the names of each directory on the way. On Linux
  a directory with the casefold attribute is not checked.
- On Windows, a listing from a directory the program holds open (`command.ListOptions.Root`, `source/local`) gives
  a directory that is a reparse point of a tag that is no name surrogate, such as a cloud placeholder, the row a
  listing by path gives it, a directory, and reports it unread, so the listing is incomplete; it listed it as
  an entry of unknown kind and dropped what it holds without saying so. A page lists it as a directory too. A lookup or a level's own entry of a
  directory gives the length a listing gives it, 0, not the length of its index.
- A library listing of an Azure hierarchical namespace that asks a failed page not to be asked again
  (a refresh) returns the failure once the client's retries are exhausted, for a directory's first page, a page
  that resolves directories and a directory lookup, as it does for a flat account; it asked again for as long as
  its context lived.
- A live walk of a directory the program may read but not search lists it again: its own entry is a stat of its
  descriptor and its entries are read through that descriptor, not through `.` in it.
- A page holding a key outside the requested prefix stops the run with exit 1, cause `protocol`, current
  objects and versions alike (`violations.raw_prefix`). SeaweedFS matches a prefix holding `//` as if folded to
  `/`, and `s3://bucket/d/a//` listed `d/a/b` and exited 0.
- The folder walk asks for at least two entries a page (`tree.page_size_floor`). With `--page-size 1` Tigris
  answered a folder with its marker alone, marked final, and MinIO a top level with one folder and then an empty
  page: the walk listed 32 and 1 of 1,235 keys and exited 0.
- A library's live page of `Limit` 1 (`source.Source.Page`) asks the store for two children, returns the first,
  and reads the same answer again for the next page. At one, a folder on Tigris paged as its marker alone, its
  `Next` empty, and the children were missing without an error.
- Listings of a store whose continuation token changes the key. Tigris and versitygw write the page's last key
  into the token as text and replace a character XML cannot carry (a control character other than tab and
  newline, U+FFFF) with U+FFFD, so the next page started in the wrong place: a 2,000-key prefix listed as 1,200
  keys, exit 0, at every worker count. A token that is exactly the last key in that form is now set back to the
  key, which both stores resume from exactly (`token_check.repaired`), by key ranges, folder by folder and in a
  library's pages and walk; an opaque token, as AWS's, holds no U+FFFD and is sent as it came. By key ranges, after a page
  that ends on such a key, Swath also lists from a start key before it, usually one request and at most four
  pages, and requires the next page to start where that listing continues, else stops with exit 1, cause
  `protocol`; when that listing would take more, the token is followed unverified (`token_check.unverified`).
  The folder walk and a library's pages do not verify the page after a token; a library walk lists by key ranges.
- `--all-versions` on Tigris continues past a key holding a control character, where it dropped the versions
  after it. Tigris writes the versions listing's `NextKeyMarker` the same way, and the next page from it came
  back empty and final: three versions under a prefix listed as one, exit 0. When a page ends on such a key and its marker is that key as XML
  text with the page's last version id, Swath now continues from the key itself, which Tigris resumes from
  exactly (`versions.markers_repaired`); tests in Tigris's form cover keys that also hold `%` or `+` (`p/a%41`,
  `p/a%`, `p/a+b`). Other stores' markers are followed as sent.
- `--all-versions` on Ceph RGW no longer stalls on a prefix or key holding `%`, and no longer stops with "raw
  listing out of order" when a range splits. RGW echoes `Prefix` and `KeyMarker` unencoded under
  `encoding-type=url`, which Swath decoded, failed on, and asked again without end (0 rows after 30 s); Swath
  no longer reads them. RGW also lists the key marker's own versions, which Swath now drops (`bound_drops`).
  Listed exactly on one single-node RGW 19.2.0 on RADOS (bluestore), three test buckets, by key ranges at page
  sizes 1, 2 and 1000; other builds and configurations are not tested.
- `--all-versions` on LocalStack follows its `NextKeyMarker`, which LocalStack sends as the raw key under
  `encoding-type=url`, as sent (`versions.markers_as_sent`): decoded, `p/a+b` became `p/a b` and listed one key
  of three, exit 0, and `p/100%` stalled. A marker that neither decodes nor names the page's last entry now stops
  the run with exit 1, cause `protocol`, and so does one that names the page's last version, in any form Swath
  reads, without a version id marker: the next page would skip the rest of that key's versions.
- Resuming a run on Tigris or versitygw, an `--all-versions` run on Ceph RGW or LocalStack, or a run on MinIO
  (an `--all-versions` one, or one started within a minute of writes), that an earlier build started keeps what
  that build saved, incomplete ranges included, since a resume checks the run's settings and not the build: list
  such a run afresh with `swath list --overwrite` instead.
- An S3-compatible store that ends a listing early is caught, where it yielded a complete-looking dataset with
  keys missing. MinIO answers a start key inside a folder with an empty or short final page while keys follow
  (when more than about `max-keys` keys start with the folder's name followed by a character below `/`); Swath
  took it as the end of the range and exited 0 (107,651 of 250,000 keys in testing). Swath now checks each such
  page against the keys and folders the run has listed and asks again; a store that keeps omitting keys stops
  the run with exit 1, cause `omitted_keys`, resumable. A page with nothing listed past it is confirmed by one
  round trip of small requests that these stores answer correctly. The check adds a few requests a run on
  correct stores (1 to 6 on AWS) and covers:
  - every range of a listing by key ranges, current objects and versions (`--all-versions`) alike: on MinIO a
    versions listing of 16,000 keys had listed 13,600 of 16,480 entries and exited 0. A versions page that may
    have cut a key's versions has that key listed again whole (`end_check.relisted_rows`), and a range whose
    page ends on its own upper bound is checked too, since that key's versions may continue. The versions of
    the last key of a page called final are confirmed, by one request on that key's own prefix
    (`end_check.group_checks`): a store that cut the versions of the last key of a listing, with nothing after
    it to contradict the page, exited 0 without them; that key is now listed again whole, or the run stops with
    `omitted_keys` where it cannot be (`end_check.groups_cut`);
  - a resumed `--sequential` chain, and a resumed first page. A resumed `--sequential --all-versions` chain
    emits each page whole, so where keys follow its final page it stops with `omitted_keys` rather than going
    on: list such a run again.

  A chain from the start of the scope follows the store's own continuation tokens and is not checked. Keys
  modified since the run started (less a minute for the clocks) never keep a chain going, so writes at the end
  of a busy bucket are not chased; but a store that keeps ending the listing below such a key stops the run
  (`end_check.young_witnesses`): on MinIO a run within a minute of the writes had listed 13,600 of 16,000 keys
  and exited 0. Younger keys listed first never hide older ones behind them: the check reads on past them, as
  far as 16 pages; past that the end is not confirmed, never certified: the range lists on once, as when keys
  follow (`end_check.young_continued`), and a second time the run stops (`end_check.unconfirmed`, cause
  `omitted_keys`, whose message says to list again) rather than certify it or call keys omitted (#265). A
  resumed `--sequential --all-versions` chain, and a versions range whose last key it has emitted in part (a key
  with more versions than a page), cannot list on and stop the first time.

- `swath du --allocated`: the view's heading says `on disk`, not `size`, and the closing line gives the space on
  disk, not the lengths.

- On Windows a read of a dataset in GCS, its manifest or a part, is retried when the service resets the
  connection, as an upload to GCS already was: the read clients of `objfile/gcs` took the SDK's own retry rule,
  which does not recognise Windows' wording of a reset (#687).

- A local listing on Linux and macOS opens every directory below the root relative to its parent's open
  descriptor (`openat`, `O_NOFOLLOW`), never by its path. A symbolic link swapped in for a directory, or for any
  directory above it, while the walk runs is not followed, so the walk does not leave its root through one; it
  counts in `unsafe_dirs` (the getdents engine counted such a link in `open_errors`). The run report's
  diagnostics gain `dir_opens` (`redescents`, `refused`, `failed` by reason, `peak_kept`, `max_kept`).
  Windows is unchanged.

- A run seeded from a counted prior (`--seed-from`) no longer slices its tiles for idle workers depending on
  whether the drainer or a worker reached the frontier window first. When the window refuses a tile (a window
  smaller than one tile, as under a small spill cap at the start of a run), the drainer admits it anyway once
  every other is drained (`window.forced`), but that refusal did not bind the window as a worker's does: when the
  drainer asked first, the idle workers split the tiles admitted until a worker was refused, and 256 workers sent
  up to 14 % more requests than one worker for the same 40,000 keys (`split.accepted_bounded`, empty children).
  The window now binds on either refusal; with spill off, as before, not on a refusal before the first rows are
  measured. Once it binds, a coarse cut's tile, the open frontier and a range that listed past its prior's count
  still split for idle workers (#653).

- A flag that takes one of a few words (`--sort`, `--format`, `--color`, `--log-format`, `--metadata`,
  `--s3-compat`, `--s3-listing`) no longer takes the flag after it as its value: `swath du SOURCE --sort -d 1`
  says that `--sort` needs a value. A 0.3 command line `swath list SOURCE --sort -o out/` read `-o` as the value
  and refused `out/` as a second SOURCE; it now says that `--sort` has no meaning for `swath list`.

- A glob that ends in a segment that can be empty no longer matches the directory's row above it: `--include
  'dir/*'` keeps what is directly in `dir/`, not the `dir/` row, which is matched as its name, `dir`, as
  [Filter rows](docs/filters.md#globs) says. The same held for `dir/**/*`, and for `--exclude`.

- A refused filter pattern is shown as it is typed in the shell, `--include '\.parquet$'`, not Go-quoted
  (`"\\.parquet$"`). A glob refused as a regular expression names the option to type instead,
  `--include-regex '\.parquet$'`, not that it is one "which --include no longer reads", and a glob with `.+`
  (`--include 'notes.+'`), which matched only names holding `.+`, is refused as a regular expression too; the
  refusal says that `\.+` keeps a literal `.+`, and a name with `.++` (`c.++`) is still a glob, as is
  `--include 'dir/.*'`: the names in `dir/` that start with a dot. A refused glob that RE2 does not take either
  (`*.parquet$`) is not offered to `--include-regex`: the message says that option refuses it and why.

- `swath du --from-dataset FILE` on a file that is not a directory says `not a directory: give the directory
  swath list -o wrote`; it said `no such directory`.

- `swath --version extra`, `swath -V list` and `swath version extra` are usage errors (exit 2): the version
  takes no argument. They printed the version and ignored the rest.

- A text output or a run report that cannot be written names the file and its directory, `text output: write
  out.tsv in ro: permission denied`, not the scratch directory or temporary file Swath makes beside it
  (`mkdir ro/.out.tsv.swath-…`, `open ro/.r.json.….tmp`); a stream whose spill directory cannot be made names
  the temporary directory, `text output: spill directory in the temporary directory /tmp: …`.

- A committed dataset of no rows prints its closing lines, `complete: 0 entries, 0 B in 0.0s → ds` and its `next:`
  line, as an empty text file does; it printed nothing.

- `swath show` on the directory of a local listing that stopped before it committed (`--max-duration`, a
  signal) says what it holds: an interrupted run that cannot resume, when it started and how it stopped (its
  `error.json`), and that `swath list SOURCE -o DIR --overwrite` lists it again from the start. It said the
  directory held "neither a dataset nor an interrupted run".

- `swath du --help` says what `--max-prefixes` counts: the prefixes of every depth down to `--depth` and the total's
  own row, so `-d 1` over two prefixes holds 3 ([Total a source](docs/totals.md)). The counting is unchanged.

### Libraries

- `reader.Limits()` gives the SeekParquet limits that open every dataset Swath writes (a manifest of about
  1.1 GiB, where SeekParquet's default is 64 MiB), with `reader.MaxParts` and `reader.ManifestKeyBytes`.
  `Open`, `OpenDir`, `OpenSnapshot` and `OpenDirSnapshot` use them when the caller's `OpenOptions` leaves
  `Limits.ManifestBytes` zero, so `view.OpenDir`, `refresh` and the replay server open a
  dataset of many parts with long keys that SeekParquet's defaults refused. A local listing whose manifest would
  pass them (keys longer than 4,096 bytes over many parts) stops before writing it: exit 1, `cause`
  `manifest_limit` (#500).
- The repository is one Go module, `github.com/varveio/swath`, and it is importable: its `go.mod` carries no
  `replace`. `github.com/varveio/swath/reader` and `github.com/varveio/swath/objfile` are packages of it, with
  the import paths they had, and no longer modules with versions of their own (`reader/v0.4.0`,
  `objfile/v0.4.0` and their release candidates stay as tagged). A program that imports only the reader still
  builds no cloud SDK and nothing of the lister. One that requires the nested `reader` or `objfile` module
  moves to this release by requiring the root module instead:
  `go get github.com/varveio/swath@VERSION github.com/varveio/swath/reader@none` (and `objfile@none`); with
  both required, Go reports an ambiguous import (#725).
- `Page` (package `source`, live) accepts common prefixes that a store sent out of byte order, and sorts them,
  where it refused the page; Backblaze B2 sends them sorted by their URL-encoded text (#722).
- `reader/listing` (experimental: it may change in any release) is the contract of the questions Swath
  answers about a listed location: `Page`, `Lookup` and `Walk`, and an inventory's `Summarize`, their requests and results, the
  common `Entry`, the `Evidence` every answer carries, the `Unread` places a walk could not read, and the error
  classes. It holds types only and imports nothing beyond the standard library.
- `reader/view` (experimental) answers those questions from an opened dataset, an inventory (`view.Open`):
  pages with opaque tokens, lookups, walks and summaries, every answer's
  evidence taken from the manifest and never wider; a key is absent only inside the listing's scope, when
  nothing in it was unreadable, and never at or under a local entry of unknown kind
  ([reader guide](reader/README.md#the-inventory-view)).
- `reader/listing`: `Evidence.Started` and `Finished` are each nil when the source does not know them.
- Package `github.com/varveio/swath/source` (experimental) answers `Page` and `Lookup` live: `s3.Open`
  (`source/s3`) opens a bucket of S3 or an S3-compatible store as a `Source`, whose pages list one level by `/` with opaque tokens and
  whose lookups answer present, absent or unknown, every answer with live `Evidence` and every error in a
  `reader/listing` class. It links no flag parser, Parquet writer or run pipeline
  ([library guide](docs/library.md)).
- A page's `Limit` bounds its children; the entry at exactly its prefix comes as `Self` beside them. No call has a
  time limit of its own: a context deadline bounds it. A lookup left unknown carries evidence whose `Unlocated` is
  nil.
- `source.Source` also walks live on S3, GCS, Azure Blob Storage (a flat namespace
  only) and a local directory. `Walk` hands a callback every entry under a prefix once, listed flat and in
  parallel; it sets no limit, and a caller stops it by cancelling its context, when it returns the context's error
  (`ErrInvalidPage` when entries a store handed on had already failed the walk's own check) and a summary that says it did not finish. Each place a local
  walk cannot read reaches the callback as an `Unread`, with a reason of the error classes, as the walk meets it,
  and the walk keeps none of them
  ([library guide](docs/library.md#walks)).
- `view.OpenDir` opens the inventory in a local dataset directory in one call.
- `source.Open` opens a `Source` from an address (`s3://BUCKET`, `gs://BUCKET`, `az://ACCOUNT/CONTAINER`) with one
  `source.Options`, through the providers the program imports: `source/s3`, `source/gcs`, `source/azblob`, or
  `source/all` for every one. An address whose provider is not imported is `listing.ErrUnsupported`, naming the
  import; an address with a key prefix is `listing.ErrInvalidRequest`. Each provider keeps its typed `Open`
  ([library guide](docs/library.md#open-by-address)).
- `WalkSummary.Complete` says a walk read everything under its prefix: it finished, handed on no `Unread` and,
  over an inventory, the inventory's coverage is complete.
- `Entry.LinkTarget` is a symbolic link's target as an inventory recorded it, in its pages, lookups and walks; a
  live source leaves it nil.
- `gcs.Open` (`source/gcs`) opens a Google Cloud Storage bucket as a `Source`, with the pages, tokens, evidence and error classes
  of S3. A lookup is absent only after a 404 with reason `notFound` and a `buckets.get` that succeeds
  ([library guide](docs/library.md#google-cloud-storage)).
- `azblob.Open(ctx, account, container, opts)` (`source/azblob`) opens an Azure Blob Storage container as a `Source`. A level that one answer
  holds is sorted from Azure's UTF-16 order into byte order; a longer level is `ErrUnsupported` from the page
  where it leaves byte order. A hierarchical namespace's directories come back once, as prefixes
  ([library guide](docs/library.md#azure-blob-storage)).
- `local.Open` (`source/local`) opens a directory the program already opened as a `Source` (Linux, macOS and
  Windows). Each page and lookup
  opens what it reads relative to that directory, one name at a time, never following a symbolic link or
  crossing to another device; a page is one directory level in byte order, a subdirectory a `dir` entry with its
  metadata, and its memory follows the page's `Limit`, not the directory's size. Names are bytes: one that is
  not UTF-8 pages and is looked up. Past a symbolic link a page or lookup is `ErrNotDirectory`. A walk takes
  `""` or a directory key and lists it with the command's parallel walker, in no key order, without changing
  `GOMAXPROCS` ([library guide](docs/library.md#a-local-directory)).
- `objfile`: an `Observer` on the context also receives a live source's requests, every attempt with its retries:
  a page as the new `ListRequest`, a lookup's HeadObject and HeadBucket as `MetadataRequest`.
- GCS: a redirect's error message leaves out the target's query. Azure Blob: the Azure SDK's log never sees an
  error answer's body, so a SAS echoed in it is not logged; Swath still reports the service's error code.
- `reader/du` (experimental) sums a walk's entries, live or from an inventory, per requested key prefix by du's
  rules: space on disk with directories' own blocks, and a file with several hard links once within each prefix.
  A local entry without its allocation or identity counts in `AllocatedMissing` or `Unidentified` and in no total,
  so `Allocated` is a lower bound of `du -sB1` on an acyclic traversal scope, also after a walk stopped early.
  It imports only `reader/listing`; `swath du` does not use it ([reader guide](reader/README.md#the-du-tally)).

### Release

- A release is one tag, `just release X.Y.Z`: it versions every package of the module, `reader/` and `objfile/`
  included. The release workflow builds as an outside project does and refuses a tagged `go.mod` that carries a
  `replace`, and a nested module under the root's path, which the tag would not version
  ([RELEASING.md](RELEASING.md#versioning)). 0.5.0-rc.1 was the last release with `reader/` and `objfile/` tags
  of their own (#725).
- The image `ghcr.io/varveio/swath` is built on distroless static for Debian 13
  (`gcr.io/distroless/static-debian13:nonroot`, pinned by digest) instead of Debian 12, whose image no longer
  receives the CA certificate and zone data updates Debian publishes for it. The user (65532), the home
  directory, `/etc/passwd` and the absence of a shell are as before (#701).

## 0.4.0

Swath lists S3 and S3-compatible stores, Google Cloud Storage, Azure Blob Storage and local or mounted
filesystems in parallel, totals their sizes (`swath du`), and writes rows as text or a key-sorted Parquet
dataset (`swath list`) that `swath show` summarizes, `swath du --from-dataset` totals and `swath resume`
continues, from one static binary per platform. 0.4.0 replaces the 0.3 tool under the same name: the command
line and the dataset format are new, 0.4.0 does not read 0.3 datasets or resume 0.3 runs, and the 0.3
documentation is at the [v0.3.2 tag](https://github.com/varveio/swath/tree/v0.3.2/docs). The entries below
describe 0.4.0 as released.

### Command line

- Commands: `swath list` (also `ls`), `swath du`, `swath show`, `swath resume`, `swath completion bash|zsh|fish`,
  and the diagnostic `swath diag list` and `swath diag count` (#394).
- Options are parsed GNU-style: short options bundle (`-vq`) and take attached values (`-d1`), a long option
  takes two dashes, options and operands interleave, and a default-on switch is turned off by `--no-NAME`.
  `-h` prints a command's short help and `--help` all of it; `swath` alone prints its short help. `-h` among
  other arguments (`swath du -h DIR`) is refused with exit 2: sizes are already human-readable.
- An option one provider has carries its prefix (`--s3-region`, `--s3-profile`, `--s3-requester-pays`,
  `--gcs-credentials-file`, `--gcs-billing-project`, `--azure-sas-token`, `--azure-assume-flat`); the options
  every object store has are bare (`--endpoint-url`, `--anonymous`, `--request-timeout` (default 30 s),
  `--ca-bundle`, `--no-verify-ssl`), and help lists them by registration, shared groups first (#338). An
  option given for another provider's source is refused.
- An unknown option is refused with a suggestion where Swath recognizes the spelling, 0.3's and GNU `du`'s
  included: `--region` suggests
  `--s3-region`, `--force-path-style` `--s3-path-style`, `--idle-timeout` `--stall-timeout`, `--compression`
  the `-o` name, `--format json` `jsonl`, `--format parquet` a dataset (`-o DIR`), and `swath du -s` the
  default `--depth 0`. `swath du` takes `--max-depth N` (as `--depth N`) and `-x` (also on `swath list`) for
  `--one-file-system`. The removed 0.3 spellings have no compatibility aliases.
- A value error names the option and the value and explains what is wanted (`--min-size "1e3": want a size such
  as 1K, ...`), and a usage error of `swath list` and `swath du` ends with the help to read. In a SIZE, `K`, `M`,
  `KiB`, `MiB` and the like are binary and `KB`, `MB` decimal; a DURATION is Go's form with `d` and `w` (`90s`,
  `1h30m`, `2d`).
- SOURCE is `s3://`, `gs://`, `az://ACCOUNT/CONTAINER` (or its `https://ACCOUNT.blob.core.windows.net/` URL)
  or a path. `s3:/bkt` (one slash) is refused naming `s3://bkt`; an unsupported scheme names the forms SOURCE
  takes, and an S3 or GCS https URL (`https://bkt.s3.amazonaws.com/p`, `https://storage.googleapis.com/bkt/p`),
  `s3a://`, `gcs://` or `file://` names the source meant.
- `--include` and `--exclude` take globs, and regular expressions (Go's RE2) take `--include-regex` and
  `--exclude-regex`; both match the key below SOURCE on every source. A glob that carries a sign of a regular
  expression (a leading `^`, a final `$`, `\d` and its kin, `.*` with `\.`, `(a|b)`) is refused with exit 2
  before any listing, naming the regex option (#526); `*\.parquet` (a quoted dot) stays a glob. The check
  catches common regular-expression spellings, not every one: a 0.3 pattern such as `--include parquet` is a
  valid glob that keeps only entries named `parquet`, at any depth, not every key containing it. Move regular
  expressions to `--include-regex` and `--exclude-regex`, and rewrite an anchored one relative to SOURCE: 0.3
  matched the whole key (for `s3://b/logs/`, `^logs/private/` is now `^private/`). On local and mounted
  filesystems an exclude ending in `/**` also keeps the walk out of the directories it matches (#504).
- `--modified-since` and `--modified-until` read a date or a time without an offset as local time (`TZ`), as
  the tables print it and `find -newermt` reads it (0.3 read it as UTC), and take the tables' form
  `2026-11-15 07:45[:00]`; `Z` or an offset is honored as given, and the run records the UTC time it names.
- `-o` chooses the output by its name: a dataset directory, `NAME.tsv` or `NAME.jsonl` optionally followed by
  `.gz` or `.zst` (in any case), `-` for stdout, or a bucket prefix with `--work-dir`. A name with anything
  else after `.tsv` or `.jsonl` (`rows.jsonl.zstd`: did you mean `.zst`) and a name ending in `.parquet` are
  refused; an existing file or a device as a dataset directory is refused with exit 2, naming what to use
  instead. A text file is always replaced, `--overwrite` or not. `--part-size`, `--part-interval` and
  `--part-max-rows` shape a dataset and are refused with text rows.
- `--report FILE` may name a device, a descriptor or a named pipe (`/dev/stderr`, `/dev/fd/3`, a FIFO), which
  is written as it is; a name whose directory does not exist is refused with exit 2 before listing.
- `swath list --progress` with rows on the same terminal is refused.

### Sources

- **S3 and S3-compatible stores.** General-purpose buckets; `--all-versions` lists versions and delete
  markers. Credentials come from the AWS SDK's default chain; those that expire (an assumed role, web
  identity, SSO, `credential_process`, container credentials, an instance role) are refreshed ahead of their
  expiry, by the smaller of 5 minutes and a quarter of their lifetime, for the source and for a bucket
  destination. On the source's listing requests, an expired-token answer also renews them, once for all the
  requests refused for the same credentials, and the request is retried once; keys that do not refresh stop
  the run with cause `auth`, saying so (#523). The report counts `credentials.refreshes` and
  `credentials.expired_refreshes`.
- **Google Cloud Storage** through the JSON API; `--all-versions` lists live and noncurrent generations.
  An error answer without a body names its HTTP status text and path.
- **Azure Blob Storage**, flat namespaces (`az://ACCOUNT/CONTAINER[/PREFIX]`), listed in byte order: names at
  U+E000 and above, which Azure lists in UTF-16 order, are reordered by an adapter whose cost the report's
  `order_*` counters show. Listings ask for the Arrow format and read XML wherever the service answers XML
  (accounts without Arrow listing, Premium Page Blob, Azurite, swath-replay), checking an Arrow page before
  decoding it; requests name service version `2026-06-06`, and the report counts pages per format
  (`list_format.*`) (#440, #451). On a 468,557-blob prefix a listing took 3.4 s and 3.9 CPU-seconds against 29.5
  s and 58 for XML ([measurements](docs/internals/measurements.md#arrow-listing-format-2026-11-10)). A page is
  1,000 entries by default, the service's 5,000 with a counted `--seed-from` prior: at 1,000 a 1.84M-blob
  container listed in about half the time and memory, for three times the requests
  ([measurements](docs/internals/measurements.md#azure-page-size-2026-11-10), #448). A flat namespace is
  established, anonymously or with a container SAS too, by the Data Lake host's 409
  `EndpointUnsupportedAccountFeatures` answer (the report's `namespace` reads `filesystem endpoint blocked`), so
  public open-data containers list without `--azure-assume-flat` (#457). An account that answers the
  namespace check only with 5xx, throttling or timeouts is asked again, as a listing page is, until it
  answers; a run that never gets an answer stops as stuck (exit 75). Only an answered hierarchical
  namespace, or an account that will not say, is refused (#607).
- **Azure `--all-versions`** lists blob versions, snapshots and soft-deleted blobs beside the current blob
  (`include=versions,snapshots,deleted`, no permission beyond listing), a name's rows consecutive, in Azure's
  order, and never split across parts or ranges; a resume restarts after the last complete name. Versions and
  snapshots are tested against recorded and synthetic listings only, soft-deleted blobs also against a public
  container. Rows carry the listing's properties the schema documents (tier, encryption, lease, tag count
  and the rest), at no extra request; `--azure-fetch-metadata`,
  `--azure-fetch-tags` (the SAS `t` permission or an Entra ID role that reads tags; a listing refused for it
  stops naming the permission) and `--azure-fetch-immutability` fill `metadata`, `tags` (JSON objects) and the
  immutability and legal hold columns.
- **Local and mounted filesystems.** A tree deeper than the system's path limit (4,096 bytes on Linux, 1,024
  on macOS) lists whole, a root that deep included: such a directory is opened one name at a time below the
  root, never following a symbolic link; a key longer than 32 KiB is left out and counted as unreadable, and
  the report's `diagnostics.source.stats.long_paths` counts the directories opened so. A `--metadata statx`
  listing records a field the filesystem does not return (blocks on some network filesystems) as null, not 0.
- **Every object store.** Credentials that will not load or are refused are reported on one line, the source
  and the first line of its cause, `--anonymous` suggested only when Swath was discovering credentials (#447);
  `-v` and the report keep the whole cause. An `--endpoint-url` with user information, a query or a fragment,
  and a SAS naming a request parameter (`comp`, `restype`, `prefix`, `marker`, ...), are refused before any
  request; endpoints and credentials are redacted in errors, the report and journal displays. A run in which
  nothing has answered (connections refused, a host not found) stops after 30 s (at most half
  `--stall-timeout`), exit 75, cause `unreachable`, naming the endpoint; once anything has answered,
  failures are retried as an outage, and the persistent-failure warning says how long retrying lasts. A
  listing of a prefix with no key warns `no key starts with "PREFIX"` (exit 0). Tests hold the requests the
  S3, GCS and Azure clients send to a wire snapshot, so an SDK update that changes them fails (#434, #446).

### Text output and the terminal

- TSV and JSONL rows use the dataset's column names for every source, chosen with `--columns`; the table shows
  a few columns for people. `--no-header` leaves out the TSV header line of `swath list` and `swath du`. In
  JSONL a binary column (a local tree's `key`, `link_target`) carries two members, `key` and `key_base64`: the
  text, null when not UTF-8, and the base64 bytes, null when UTF-8.
- `swath list`'s table puts the size first, heads a local tree's keys `path`, sizes `kind` to the usual kinds,
  ends a symlink's row with ` -> TARGET`, heads its local times with the zone's abbreviation
  (`last_modified (CET)`) and prints `-` for a missing value.
- `swath list -o DIR` and `-o FILE` print nothing on stdout, except the report with `--report -`. A text file
  written inside the local tree it lists is left out of the listing, with its temporary file and the run's
  scratch directory (#531).
- The progress line reads objects, bytes so far, elapsed, rate, then parts and (for an object store) in flight
  and API calls; while every request fails it shows `retrying: CAUSE`. `swath du` shows it on a terminal while
  it lists and erases it before its output.
- A run's closing lines state the result: `complete: 60,010 objects, 5.55 TiB in 4.2s · 14,391 keys/s → ds1 (1
  part, 279 KiB)`, then `next: swath show ds1 · swath du --from-dataset ds1` (or `swath resume DIR`). No rate
  under 2 s; a filtered run says `3 objects kept, 1 filtered out`, an interrupted one `7,003 saved, 12,003
  listed`, a resume the dataset's total with the rows from earlier attempts, `swath du` its total row's counts.
  API calls, in flight, throttles, retries, the estimate and peak RSS print with `--stats`, only those that
  happened. The verdict reads the same in the closing lines, `swath show` and `swath du --from-dataset`:
  `complete`, `partial: 1 unreadable entry`, `partial: --max-keys reached`, `stopped: --max-duration reached`,
  `interrupted`; the warnings that explain it print before it, and no error line repeats it (one remains under
  `-q`, which prints no closing line).
- The warning that names entries that could not be read gives their paths relative to SOURCE. A stop by
  SIGTERM says `stopped by SIGTERM`. `-v`'s start line shows the attempt id's first 8 characters. The tmpfs
  spill warning is printed at a run's first spill.
- A name from the source that reaches stderr (a path, a key, a provider error, a dataset's recorded source)
  cannot forge a `swath:` line or send terminal control sequences: text lines write control characters, line
  separators and invalid UTF-8 as visible escapes, JSON log lines as `\u` escapes (#521).
- `swath show` prints the verdict first, then labelled lines in reading order: source, when it was listed (local
  time), contents with the object bytes and grouped counts, coverage with the filters' rules, storage last;
  each layer is named (the SeekParquet format and draft, the schema id, the Swath metadata version).
  `swath show MISSING` says `no such file or directory`. `swath show --journal` prints the journal's private
  format, a diagnostic that may change in any release.

### `swath du`

- `swath du SOURCE` on a terminal, without `-d`, `--sort` or `--format`, draws the largest prefixes and objects
  at whatever depth they are, filling the terminal: a tree, largest first, each line with its size, its count
  (`12.0k`), its share of the total, a bar (20 cells from 100 columns), the date of its newest object (local,
  the zone named once) and its path. As the terminal narrows the bar goes, then the share, then the date; a
  long path is cut in the middle, so no line wraps. Each parent's other children fold into one `(N more)` line
  carrying their sums and newest date, so every level adds up; no line goes to an entry under 0.5 % of the
  total, so the largest prefixes open, a long tail of small ones stays folded, and the view ends early when
  nothing above that is left. A `!` after the size marks a line whose sums
  leave out a directory that could not be read, and one line under the view says so (`-v` names them). Every
  figure is exact, and memory stays small: a complete prefix is kept only among the 100 largest of its depth,
  and a prefix cut by a range's edge completes once the ranges on both sides are listed. Color follows
  `--color` and `NO_COLOR`. The report's `diagnostics.totals_view` counts what the view kept, dropped and
  merged. The tree with shares is `dust`'s and `pdu`'s idea (both Apache-2.0), implemented from their
  documented behavior.
- A pipe, `-d N`, `--sort` and an explicit `--format` print rows per prefix. Each row carries both byte
  figures under the dataset's names, `size` (the lengths) and `allocated_bytes` (a local file's blocks; null
  for a bucket), with `size_missing` and `allocated_bytes_missing` (a figure no counted object had is null,
  one some had is their sum beside the count of the others, an empty prefix's is 0), `max_last_modified` (the
  newest time under the prefix; a hard-linked file counted under another name adds none), `row_type` (`total`
  or `prefix`), `primary`, `sort` and `links_once` (whether the listing reads links). `--allocated` puts the
  allocated bytes first and makes `--sort size` order by them; `--apparent-size` is the default, and the two
  together are refused. The report's `output.totals` takes the same names. A local directory that could
  not be read has null `objects`, `dirs`, `size` and `allocated_bytes` (`\N` in TSV), where an empty one has 0.
- The table shows one figure, `size` (or `on disk` with `--allocated`), the counts with grouped digits, each
  prefix's newest time in local time to the second under a heading naming the zone, and each path indented
  two blanks a level; an unknown figure is `-`, a partial one `>= ` its lower bound, a directory that could not
  be read `-`. The total row is named by SOURCE as typed (`s3://bkt/logs/2026/0 (total)`); TSV and JSONL give
  it the key prefix SOURCE names. For a local tree a line on stderr gives the totals of both figures
  (`100 MiB in 6 files · 36.4 MiB on disk`); `-q` leaves it out. `swath du DIR` on a dataset directory prints
  a hint naming `--from-dataset`.
- `swath du --from-dataset DIR [SOURCE]` totals a committed local dataset instead of listing again: the same
  view, rows, depths, orders, formats and filters as `swath du` of the source, read in one parallel pass over
  the columns the totals need (#392). SOURCE is the dataset's source or a path or URL below it, a file
  included; any other SOURCE is refused naming the dataset's source, and a symbolic link there is refused.
  Stderr names the dataset's source, when it was listed (local time) and its coverage, and JSONL rows carry
  it as a `dataset` member with the filters; a dataset that is not complete prints its totals and exits 3. A
  dataset listed with `--metadata names` totals as the live run does. Any manifest Swath may write is read,
  as `swath show` reads it. A dataset does not record which directories could not be read, so their rows
  show 0 there. Options that shape a listing, a dataset in a bucket and an interrupted run are refused.

### The dataset

- A dataset is a SeekParquet dataset, format 1 draft revision 1 (`format_version` 0, `draft_revision` 1),
  with the Swath dataset profile ([docs/dataset.md](docs/dataset.md)): `manifest.json`, installed last, commits
  the parts, and `extensions.swath` carries `"version": 1` first. `reader` and `swath show` open a
  SeekParquet manifest without `extensions.swath` (a generic dataset) and refuse one whose `extensions.swath`
  lacks `version` 1. SeekParquet is pinned at its release `go/v0.2.0`, which fixes the format. A
  part's pages end at 1,024 rows or at 4 MiB of keys (the writer recipe `swath/parquet-r5`).
- Schema ids follow `swath/<row-contract>/vN`: `swath/s3-objects/v1`, `swath/s3-versions/v1`,
  `swath/gcs-objects/v1`, `swath/gcs-generations/v1` (with a required `is_latest`), `swath/azure-objects/v1`,
  `swath/azure-versions/v1` and `swath/local-entries/v1`. One concept has one name in every schema:
  `last_modified`, `created_at`, `deleted_at`, `accessed_at` for times, `md5`, and `storage_class` for Azure's
  access tier too (with `storage_class_inferred` and `storage_class_changed_at`); a local `kind` is lower case
  (`file`, `dir`, `symlink`, ...). Every part has every column of its schema id.
- One provider token on every machine surface: `s3`, `gcs`, `azure`, `local` (the manifest's `source.kind`, the
  report's `source.name`, the journal's provider).
- The manifest's `coverage.complete` is true when nothing is missing: the listing reached the end of its scope
  and read every entry; filters do not make a dataset partial. `coverage.unreadable` counts the entries that
  could not be read. `coverage.filters` is a list of `{"filter": NAME, "value": VALUE}` named for the options
  (`modified_since`, `one_file_system`, `no_dirs`, ...; `null` for a switch). `collected` records the metadata
  tier and the optional columns the run asked for, and `committed_object_bytes` is absent when an object's size
  was not read (`--metadata names`). A local listing records its filesystem's space (`filesystem`:
  `total_bytes`, `free_bytes`, `available_bytes`) (#503). A dataset holds at most 100,000 parts: a run that
  would pass it stops with exit 1, cause `part_limit` (#251).
- A committed sorted dataset with rows carries `cuts.txt` beside its manifest (an empty one has none): its key
  distribution in the cut file format (a cut at key page ends, at most 262,144 lines and 16 MiB), written last,
  after the run report, a resumed and an overwritten run's included. A run that cannot write it (in a bucket,
  within a time bound of its own) warns and stays committed.
- `swath list -o s3://`, `gs://` or `az://` prefix with `--work-dir DIR` writes the dataset to a bucket; the
  destination takes its own credentials, region and endpoint (`--output-*`).

### Runs: outcome, resume and refresh

- `complete` means nothing is missing, everywhere: the outcome, the report's `outcome.complete`, the
  manifest, `swath show` and `swath du --from-dataset`. The outcome class of a run that did what it was asked
  is `ok` (a `| head` run is `ok` with `complete` false); `stop_reason` is `end_of_scope`, `max_keys` or
  `downstream_closed`, absent for a run that wrote no output; a partial dataset (exit 3) gets no `error.json`.
- A full disk or a full quota (EDQUOT) exits 74 (`disk_full`, cause `no_space`), and spill waits on either.
  An exit-1 run's `resumable` says what `swath resume` does: true for a journaled run stopped by `auth`,
  `access_denied` or a disk error, once the cause is fixed; false for `not_found`, `region_redirect` and
  another process's output (#517, #518).
- SIGHUP (a closed terminal or SSH session) stops a run as SIGTERM does: its outcome is recorded (class
  `terminated`, `stop_source` `sighup`) and the process dies by the signal (129); under `nohup` it stays
  ignored. Exit 2 with no outcome is a crash (a panic, SIGQUIT), resumed as a kill. A stuck run without an
  output directory writes its goroutine dump to a file in the temporary directory and names it.
- A dataset run that no request ever answered (exit 75, cause `unreachable`) and that published no part removes
  its journal and work files, so the corrected command runs on the same `-o`.
- `--overwrite` keeps the previous dataset readable until the new one commits: the new run lists into
  `.swath/next/` and its commit installs the new dataset in place of the old one, whose parts are removed
  after. A run that fails or is stopped before its commit leaves the previous dataset whole, and a stopped
  object-store run waits there for `swath resume DIR`. The installation moves the previous dataset aside,
  its manifest first and synced before anything else moves, then the new one in. One refused while the
  previous dataset moves aside puts it back, the other entries synced before the manifest returns: the
  previous dataset is readable again and `swath resume DIR` installs the replacement later. One that stops
  part way (a crash), fails once the previous dataset is aside, or cannot put it all back leaves the directory
  with no dataset, never a manifest naming missing parts, until `swath resume DIR` or a new `--overwrite`
  finishes the installation; the error of one that failed says so (#610). The report's `output.replaced`
  says whether the commit replaced a dataset. A directory an interrupted 0.3 run left (`.swath-state.json`
  or `.swath/checkpoint.sqlite`) is replaced by `--overwrite`, and `swath resume` refuses it as written by
  0.3.
- Dataset runs of S3, GCS and Azure Blob keep their journal and resume on Linux, macOS and Windows. On
  Windows directories are synced with `FlushFileBuffers` and renames are written through; an output whose
  filesystem refuses a directory sync is refused when the run starts, with the filesystem's error. A rename
  blocked by a file another program holds open fails after two seconds naming that cause; an `--overwrite`
  refused so is put back as above, and `swath resume` installs the replacement once the reader is closed.
  Power loss is safe on local NTFS; on ReFS or an SMB share a crash or kill is recovered, but a power loss
  may lose the latest part names (#605). An upload to a GCS destination whose connection the
  service reset is retried there as on other systems (#611).
- A run that writes to a bucket is resumed by its work directory, which may have moved to another path or
  machine; the bucket, prefix, endpoint and region stay as recorded (#515).
- `swath resume DIR` writes `run.json` beside the dataset as any run does, and a `--report FILE` only when
  given one.
- Sorted output needs no merge pass: rows listed ahead of the output wait in memory (`--sort-buffer`, by default
  1/16 of the least of physical memory, the cgroup limit and `GOMEMLIMIT`, at least 128 KiB and at most 1 GiB,
  and 128 MiB when no memory limit can be read) and then in spill. Without `--spill-budget` spill may use the
  spill filesystem's free space after the reserve: all of it for a dataset in a bucket, half of it otherwise; a
  frame the cap would refuse rereads the free space, and so does the run every 2 s while the cap holds it back,
  so a disk grown under a live run is used without a restart. `--spill-budget` is a fixed cap.
  `diagnostics.resources.spill` says what set the cap (`max_by`), the cap at the start and the end, and how often
  it rose.
- A sorted run whose spill cap is far too small says so: once spill has stood refused with workers waiting on
  it for 2 minutes, the error event `spill_pressure` names the wait, spill and its cap, the output's rate and
  the remedy (with the default cap, grow the spill disk or free space on it; with `--spill-budget`, stop and
  resume with more), and repeats every 30 minutes (`order.spill_pressure_since` in `progress.json`).
  `--spill-wait-timeout DURATION` (default 0: wait) stops such a run instead: exit 74, cause `spill_budget`,
  `stop_source` `spill_wait`, resumable with more disk or a larger cap (#535).
- `--seed-from DATASET` (or a cut file) divides a relisting along the previous dataset's keys, from its
  `cuts.txt` when it matches the manifest, else its parts' page index; a bucket dataset's `cuts.txt` can be
  copied and passed as a cut file. A counted prior is listed front to back through a frontier window (8 million
  rows, fewer when `--spill-budget` and `--sort-buffer` hold less), so rows listed ahead of the output stay
  near the window and such a relist needs a fraction of a cold run's spill; with durable spill the window
  evicts drained certificates while live spill is past half the cap (#535). The report's `invocation.prior`
  names the prior (`cuts_file`, `cuts_refused`), `diagnostics.resources.window` the window, and the range
  engine counts `seed.from.merged` and `seed.from.plan_errors`; `swath diag list --seed-from-tile-pages` sets a
  tile's pages (32) and `--seed-from-window-rows` the window's rows.
- A resume replays durable-spill certificates through the parallel tail: on 28 production key lists a resume
  took 0.67 to 0.82 times a fresh run's wall (10 of those lists), with keys identical to an uninterrupted
  run's (#288). The certificate limits scale with the spill cap, one slot per 64 KiB, up to 262,144 certificates
  and 512 MiB of their metadata, with a ledger history of four records per slot, at least 40,000; a resume
  counts the certified files it kept as free space (#513). `progress.json` counts the bytes a resume's
  certificate scans read (`scanned_bytes`), so a long scan is not stopped as stuck.
- The report says where a sorted run's workers waited and for how long (publish, admission, idle, refused
  spill; live in `progress.json`), and the range engine's `awaited.*` counters why the range the output waited
  for was or was not split (#535).

### Run report and logs

- The run report (`run.json` beside a dataset, `--report FILE`, `--report -`) is `report_version` 1: a stable
  core (`build`, `attempt`, `run`, `invocation`, `outcome`, `timings`, `process`, `output`, `args_hash`,
  `requests`, `cost`) and one `diagnostics` member, whose names follow the algorithm and may change in any
  release. A name says its kind of extreme: `peak_` a high-water mark over time, `max_` a limit or the largest
  value over rows or items. `build.version` and `--version` print `0.4.0`, never `v0.4.0`.
- A run has an id, `run.id`: the same for a run and every resume of it, also in `error.json`, `progress.json`
  and the log events' `run_id`.
- Every time in a JSON file or event (report, `run.json`, `error.json`, `progress.json`, the manifest, the
  journal, the log's `ts`, `coverage.filters`, `swath du`'s `max_last_modified` and provenance, the trace) is
  RFC 3339 in UTC with exactly six fraction digits: `2026-11-15T12:00:00.137198Z`.
- `progress.json` (`progress_version` 1) has `attempt_id`, `run_id` and `state` (`listing`, `draining`,
  `publishing`, `done`, `failed`), is written a last time with the final counts, and names its counts as the
  report does (`rows_fetched`, `rows_emitted`, `object_bytes`, `parts_written`, `http_attempts`, ...).
  `output.object_bytes` and `committed_object_bytes` are absent when an object's size is unknown.
- `--log-format json` writes stderr as events: the envelope has `attempt_id` and `run_id`; every `warning` has a
  `code`; `cause` is always a label (a retry's failure class, `http_STATUS`, `timeout`, `connection` or
  `unreachable`) and the free text is `error`; durations are integers (`latency_us`); `start.destination` is
  `-` for stdout and `start.source` is spelled as the manifest's `source.uri`. The `outcome` event carries
  `status`, `complete`, `stop_reason` and `unreadable`.

### Libraries

- The nested modules `github.com/varveio/swath/reader` and `github.com/varveio/swath/objfile` are tagged with
  Swath's version (`reader/v0.4.0`, `objfile/v0.4.0`) at the release commit, so
  `go get github.com/varveio/swath/reader@v0.4.0` works; both are at version 0, with no API promise.
- `reader` opens and reads; it does not judge a dataset. `Open` and `OpenDir` take
  `seekparquet.OpenOptions` and expose the manifest's source, scope, coverage and `collected` through
  `Metadata()`; part digests are not checked on read, and `IsRefusal` tells the data's refusals from other
  errors. It keeps the schema registry (with version-column roles as `VersionSpec`), `CheckSchema` and
  concrete typed decoders (`DecodeS3Object`, `DecodeAzureObject`, `DecodeLocalEntry`, which keeps every
  filesystem column and its nulls, and the rest); `CheckSchema` prints an unannotated column's logical type as
  `NONE`. A local `CountRows` and `Sum(size)` include directories and their own `st_size`, and sums skip null
  sizes: request `CountNulls` and `CountAbsent` to detect unknown bytes under `--metadata names`;
  scanning, aggregation and browse pages go through SeekParquet (`Dataset.SeekParquet()`: `Plan.ScanParallel`,
  `Dataset.Aggregate`, `Dataset.Page`, `Dataset.Scan`), which owns read statistics, limits and their errors
  ([reader guide](reader/README.md)).
- `objfile` pins objects across opens and restarts (`Pin`, `Restore`, `Pinned.Snapshot`), parses dataset roots
  (`ParseLocation`), and checks every ranged read against the offset served. `objfile/remote.OpenWith(ctx,
  location, remote.Options{...})` opens a location with a GCS credentials file, an endpoint, an S3 region and
  profile, an Azure SAS and a request timeout (default `DefaultRequestTimeout`, 2 minutes), so an Azure
  container on Azurite or the replay server can be read (#384); `remote.Open` is `OpenWith` with the zero
  `Options`, and `OpenDestination` takes the same struct, its write fields (`GCSWrite`, `S3Write`,
  `AzureWrite`) the destination's only. GCS Application Default Credentials keep the auth library's own
  clients, so an X.509 workload identity configuration gets its mTLS client.

### Release

- One archive per target (`linux-amd64`, `linux-arm64`, `darwin-amd64`, `darwin-arm64`, `windows-amd64`)
  holding static `swath` and `swath-replay` binaries with `LICENSE`, `NOTICE` and `THIRD_PARTY_NOTICES`, an
  SPDX SBOM, `SHA256SUMS`, keyless cosign signatures and build provenance; multi-arch images
  `ghcr.io/varveio/swath` (distroless static) and `ghcr.io/varveio/swath-replay` (`scratch`), running as
  `65532:65532`. `THIRD_PARTY_NOTICES` is generated by `notices.sh`: it carries each linked module's license
  and the NOTICE files of those that ship one, and the build fails on a linked module whose license is not
  recognized or not allowed.
- `swath-replay`, in the same archives and as its own image, serves a recorded listing back through S3's
  `ListObjectsV2` and, with `--protocols`, GCS's `objects.list` and Azure's flat `List Blobs`, from one
  sorted-Parquet fixture, with per-route latency profiles (`--inject-latency`), to test and benchmark a lister
  without the bucket ([swath-replay](docs/internals/swath-replay.md)).
- `swath diag list --trace FILE` writes an object-store listing's run trace (JSON Lines), from which the site's run
  report is drawn (#536).
- Built with Go 1.27.4. azblob 1.8 links `apache/arrow-go` into the binary (about +4.8 MB).
- `just release` creates the three module tags, and the release workflow refuses a release whose module tags
  are missing or name another commit.
- Documentation at [swath.varve.io](https://swath.varve.io/): the user guide by the question asked, one
  generated reference page per command, and a field guide at `/field-guide/` on how the engine divides,
  orders and resumes a listing, drawn from the home page's run, whose report is at `/runs/noaa-gestofs-pds/`.

## 0.3.2 — 2026-09-03

### Fixed

- The listing pipeline's shared channel no longer wakes every parked fetch worker for each page the
  output stage drains. With 2,048 workers behind a 50,000-entry budget that broadcast cost the single
  consumer more time per page than the sink write itself and capped billion-object TSV, JSONL,
  Parquet and `--sort` runs at roughly 2,600 pages/s regardless of writer count; the channel now
  relays one wakeup per released page and the admitted sender relays onward while budget remains
  (#206). Backpressure semantics (`--object-listing-queue-size`) are unchanged.
- Per-page row tallies (objects, common prefixes, delete markers, object bytes) are computed on the
  fetch worker that built the page and merged by the output stage in constant time, instead of being
  walked entry by entry on the single consumer thread.

### Added

- `client_cost[]` gains a `channel_receive` span (`swath.channel.receive.latency`): the consumer
  stage's own wait to take each envelope off the shared channel, the complement of `emit` on the
  consumer's timeline.

## 0.3.1 — 2026-09-01

### Changed

- The `swath-replay` sorted `delimiter=/` skip-scan reopens its key cursor through the Parquet
  page index when a common-prefix successor provably lies beyond the current data page, instead of
  decoding every key in the skipped subtree; a successor that can still occur on the current page
  keeps the forward cursor. Responses are byte-identical; wide directory probes over skewed
  fixtures drop from hundreds of milliseconds to tens.
- Replay meters gained `swath.replay.delimiter.skipscan.decoded_key_rows`, `.page_reseeks`, and
  `swath.replay.delimiter.reader_pool.readers_opened`; `.skipscan.row_group_opens` now counts
  cursor opens as operations, since a reseek can reopen the same physical row group.
- Sorted-serving documentation now states the order-checking scope explicitly: request-time
  cursors verify the rows they decode and refuse on disorder, while page-index and routing-index
  shortcuts deliberately leave other rows unread. The behavior is unchanged.
- The `swath` CLI is unchanged in this release.

## 0.3.0 — 2026-09-01

### Changed

- Parquet output now exposes `key` as a STRING logical column while retaining its byte-identical
  BINARY storage. Downstream DuckDB, Spark, pandas, and similar queries therefore see the column
  type change from BLOB to VARCHAR and may need to update blob comparisons, casts, or functions.
- Parquet output now rejects malformed UTF-8 key bytes with a typed output error. Legacy captures
  containing non-UTF-8 keys remain readable, but they can no longer be re-published as Parquet or
  sorted into a new dataset by `swath-replay sort-fixture`. A `swath list` run, with or without
  `--sort`, cannot produce such a key.
- Sorted output finalizes through a single reference-routed pipeline: page-run staging, catalog
  validation with heap and file-descriptor admission, a bounded cascade, header-only segment scans,
  one router assigning complete part plans with dense ordinals, and admitted parallel encoders. Part
  geometry is reproducible across encoder counts, and a budget too small for the work refuses
  resumably before the pass it cannot run opens its channels or writers. The range-parallel
  finalization layer is gone.
- Sorted-merge parallelism moved from `-Dswath.sort.merge-parallelism` to
  `--tune sort.merge-parallelism` and now caps final encoders rather than splitting the keyspace
  into contiguous ranges. Part count follows the data, `final-file-bytes`, and the heap-admitted
  reference cap rather than parallelism. The `swath.sort.min-parallel-staged-bytes` floor that kept
  small sorted runs serial and the `swath.sort.segment-row-group-bytes` property are removed with
  their mechanisms; `swath.sort.final-row-group-bytes` now also prices encoder heap admission; and
  the new `swath.sort.final-page-rows` sets the final file's page granularity.
- Sorted finalization is separated from dataset publication, with a distinct publisher and
  committer. Until the committer returns, the previously published dataset and all
  checkpoint-owned staging are untouched, so an interruption, a crash, or a capacity refusal
  before publication is resumable and only disposable staging is swept. A deterministic
  finalization failure remains fatal.
- The page-run staging container is version 4 with no legacy read path. A sorted run interrupted
  under 0.2.4 cannot be resumed by 0.3.0 and must be restarted. Published datasets are unaffected.
- Sorted parts are numbered from zero (`part-00000.parquet`). The footer's `swath.sort.file_index`
  stays one-based. Final sorted files now pin their physical layout — 1,024-row data pages, an
  8 KiB dictionary page, and 1,024-byte column-index truncation — instead of taking the Parquet
  library's defaults.
- `ZSTD1` is the default staging segment codec for sorted output, holding about 29% less staging
  disk than `LZ4` on the measured corpus.
- The `_swath_summary.json` `sort` block gained the finalization pipeline's evidence, dropped
  `merge_boundaries_ms`, and pins `buffer_sort_fallbacks` to `0`. The
  `swath.sort.merge.range.latency` and `swath.sort.merge.boundaries.latency` meters are replaced
  by the `swath.sort.pipeline.*` family. `schema_version` remains `2`; every other report change
  this release is additive.
- The supported CLI surface is documented in `docs/cli.md` and enforced by a coverage test.
  `--engine-toggle` and `dump-run` are hidden, and `--tune help` declares each key as stable,
  experimental, or diagnostic. The stabilization itself renamed and hid nothing that was
  supported and changed no option's behavior.
- `--tune parquet.writers` accepts 2 through 64; counts above 4 are admitted against available
  heap.
- Dataset manifests are published only at completion, publication ownership is centralized, and
  part digests are computed while writing.
- A fresh run whose seed request cannot reach the endpoint fails immediately with
  `seed_endpoint_unreachable` instead of spending the transient retry budget. Directory fsync
  degrades to a no-op only for filesystems on an explicit allowlist; other failures are fatal.
- The shipped dependency closure is pinned through version constraints and no longer contains
  netty. A build check asserts that each application distribution ships at most one version of
  each module, and the container images move to digest-pinned Temurin 25 bases.

### Added

- `--compression` applies gzip or Zstandard to table, TSV, and JSONL output, to a stream or a
  file. TSV and JSONL can additionally publish bounded multi-writer directory datasets with
  manifests and `_SUCCESS` markers.
- `--format discard` runs the listing pipeline without materializing rows, for separating
  object-store cost from output cost.
- `--writeback-size` periodically forces already-emitted bytes for open dataset parts and sorted
  Parquet final files. It is a performance control and does not change the durability boundary.
- `--tune sort.keep-staging=on` retains checkpoint-tracked staging segments after a successful
  sorted publish, for diagnostic merge replay.
- Direct Parquet and partitioned text output share a resource-admitted writer pool, and run
  reports expose writer-pool saturation, per-lane work, finalization, and publication evidence.
- `swath-replay` is published as a named toolkit with release packaging and runtime attestation.
- `docs/cli.md` documents the supported CLI surface.

### Fixed

- Replay honors S3 continuation-token precedence over `start-after` and renders timestamps
  correctly outside UTC.
- An oversized sorted-output overlap component spills its reference coordinates to staging instead
  of exhausting merge memory.
- Writer shutdown admission no longer stalls, and dataset publication cleans up correctly on
  failure and cancellation paths.
- `--bearer-token-command` output, stream close, and process teardown are bounded.

### Performance

- S3 responses are streamed, canonical timestamps parse through a faster path, redundant checksum
  conversion was removed, and partitioned TSV writes UTF-8 bytes directly.
- Sorted finalization matched or beat the range merge at every parallelism measured, and handles a
  heavily overlapping keyspace the range merge could not partition.
- Replay serves sorted fixtures and cold pages at a cost proportional to the answer.
