# swath 0.5.0-rc.6

<!-- Links are absolute and pinned to the tag: the release body does not resolve repository-relative links. -->

## User-facing changes

Swath lists object stores and filesystems in parallel: it shows where the space went, and saves a sorted
Parquet inventory you can query without listing again. 0.5.0-rc.6 continues 0.4.0: the same commands and the
same dataset format, a 0.4.0 dataset reads as before, and the changes below. It also makes Swath a Go library.
[Start here](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/start-here.md); the documentation is also
at [varve.io/swath](https://varve.io/swath/).

This is a release candidate, a rehearsal of the publish path. Its binaries report `0.5.0-rc.6`; it is published
as a GitHub pre-release, and its images carry only the `0.5.0-rc.6` tags, with no `latest` and no `0.5`. It is
not promoted: 0.5.0 will be a fresh build. It follows 0.5.0-rc.5 and adds three things to it: a refresh from Go
saves a partial read and records the places it could not read, a Windows listing records each row's volume at
the default tier and reports a file it cannot open, and `--version` prints the website's address. Against
0.5.0-rc.1 it also adds the listings of Azure hierarchical namespaces, Cloudflare R2, Backblaze B2 and Vercel
Blob, one Go module in place of three, the image's new base and the signed darwin and Windows binaries
([Release candidates](https://github.com/varveio/swath/blob/v0.5.0-rc.6/RELEASING.md#release-candidates)).

- **`swath du` on a local tree leads with the space on disk**, as `du`, ncdu, gdu and dust do: the table's and
  the view's figure is `on disk`, `--sort size` orders by it, and the closing line gives it. A directory's own
  blocks count in it, as `du` counts them, so without a size or time filter a tree's total is below
  `du -sB1`'s by the source directory's own blocks (How sizes are counted lists the other differences).
  `-A` (`--apparent-size`) shows the lengths, as 0.4.0 did. A listing that reads no blocks (`--metadata names`), an
  object store and a saved dataset without allocated bytes lead with the lengths. `--allocated` now only
  requires the space on disk, and its heading and closing line say `on disk`
  ([How sizes are counted](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/totals.md#how-sizes-are-counted)).
- **A listing no longer misses keys silently on an S3-compatible store that ends it early.** MinIO answers a
  start key inside a folder with an empty or short final page while keys follow; 0.4.0 took that page as the
  end of the range and exited 0 (107,651 of 250,000 keys in testing). Swath now checks each such page against
  the keys and folders the run has listed past it, or, where there are none, by one round trip of small
  requests these stores answer correctly, and asks again for a page proved wrong. A store that keeps omitting
  keys stops the run with exit 1, cause `omitted_keys`, and the run can be resumed. On the AWS listings
  measured, of 2,180 to 62,557 keys at 1 and 64 workers, the check added 1 to 6 requests a run
  ([2026-11-25](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/measurements.md#the-end-check-of-s3-listings-2026-11-25)).
  Versions listings (`--all-versions`) are not checked yet
  ([S3-compatible stores](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/sources/s3.md#s3-compatible-stores)).
- **Azure Blob accounts with a hierarchical namespace are listed** (Data Lake Storage Gen2), directory by
  directory: `swath list`, `swath du` and a dataset work, the rows are in byte order as on a flat account, and
  each directory is a row too (a key ending in `/`). The source must name a directory (a prefix ending in `/`,
  or the container). Not yet there, each refused with exit 2: `swath resume`, `--seed-from`, `--all-versions`,
  `--sequential`, `--max-keys` and `--trace`
  ([Azure Blob](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/sources/azure.md)).
- **Cloudflare R2 is listed folder by folder.** R2 does not list keys in byte order, and by key ranges one
  listing there missed 40 keys and exited 0. `--s3-listing auto|range|tree` chooses the listing; `auto`, the
  default, walks folders on R2 and lists by key ranges on any other store. The folder walk reads each folder
  whole and sorts it, so its output is in byte order as before; it holds at most 64 MiB of entries for one
  folder and 256 MiB at once (past that the run stops, exit 1, cause `folder_limit`), takes no `--all-versions`
  or `--seed-from`. Its dataset runs keep a journal and `swath resume` continues them: the resume reads again
  the folders on the path to the last saved key and lists on from there. The run report's
  `diagnostics.source.stats.listing` says which listing a run used
  ([Cloudflare R2](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/sources/s3.md#cloudflare-r2)).
- **`--s3-compat auto|s3|r2|b2` and Backblaze B2.** `--s3-compat` says which S3-compatible store a bucket is
  on; `auto` reads the endpoint's host name, and `r2` or `b2` name the store behind another one. On B2 a
  listing of current objects continues past a page that ends on a 1,024-byte key, where B2 refuses its own
  continuation token, and `--all-versions` pages, which B2 sends out of S3's order, are repaired. A dataset
  cannot be written to B2, which has no conditional writes
  ([S3-compatible stores](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/sources/s3.md#s3-compatible-stores)).
- **Vercel Blob is a source.** `vercel://store_ID[/prefix]` lists the current blobs of one store for
  `swath list`, `swath du` and a dataset, with the store's token in `BLOB_READ_WRITE_TOKEN`. It is walked
  folder by folder, with four workers by default, and `swath resume` continues a dataset run as it continues
  an S3 folder walk; no versions
  ([Vercel Blob](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/sources/vercel.md)).
- **`--all-versions` on S3 and S3-compatible stores** stops (exit 1, cause `protocol`) on a key with a second
  entry marked latest, instead of writing two `is_latest` rows
  ([Every version](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/all-versions.md)).
- **Windows local trees.** The default stat tier fills `allocated_bytes` (the space on disk) and `inode` (the
  file ID) from the directory listing Swath already reads, with no call per file, so `swath du` leads with the
  space on disk there too and takes `--allocated`. It also fills `dev`, the serial number of the volume the
  entry is stored on, read once per directory. `--metadata links` opens each entry through a handle for its
  link count, so `swath du` counts a hard-linked file once and says so (`links_once`); it costs an open per
  entry, which the run report counts in `entry_handles`. An entry that tier cannot open (denied, pending
  deletion, or replaced since the directory was read) is left out and reported unread, so `swath list` exits 3,
  as an entry whose stat fails does on Linux and macOS.
  `--one-file-system` is accepted, and a junction or a volume mount point is listed as kind `symlink` with its
  target in `link_target`, and never walked
  ([Local and mounted filesystems](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/sources/local.md#options-for-this-source),
  [Hard links](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/totals.md#hard-links)).
- **Local walks on Linux and macOS.** Every directory below the root is opened relative to its parent's open
  descriptor (`openat`, `O_NOFOLLOW`), never by its path, so a symbolic link swapped in for a directory while
  the walk runs is not followed and the walk does not leave its root through one; it counts in `unsafe_dirs`,
  and the report's diagnostics gain `dir_opens`. On macOS, `--one-file-system` also checks each opened
  directory's volume, so a scan rooted at `/` stops at the APFS Data volume even where its device number
  matches System's
  ([Local and mounted filesystems](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/sources/local.md#options-for-this-source)).
- **Azure Blob `--include` narrows the listing.** An `--include` with a literal leading prefix lists only that
  prefix, as on S3 and GCS. A prefix the source URL cannot carry beside its SAS is not narrowed, and the report
  says so (`invocation.narrowing` `provider_declined_prefix`)
  ([What narrows the listing](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/filters.md#what-narrows-the-listing)).
- **`swath show` and the manifest.** A dataset's manifest records the build that wrote it
  (`extensions.swath.written_by`: tool, version and revision); the member is optional, so older readers ignore
  it and older manifests open without it, and `swath show -v` prints it. `swath show` names a dataset's
  storage by its Parquet parts and schema, and `-v` adds the SeekParquet format id. On an interrupted run it
  prints when the run started, its command and the parts saved, and `-v` adds the journal version and the
  identity a resume must match
  ([`swath show`](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/commands/swath-show.md),
  [The `swath` extension](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/dataset.md#the-swath-extension)).
- **Live listing from Go.** Package `github.com/varveio/swath/source` opens an S3 bucket or an S3-compatible
  store, a GCS bucket, an Azure Blob container, a Vercel Blob store or a local directory (Linux, macOS and
  Windows) as a `Source`, and asks it during the program's own run for a page of a prefix's children, a lookup
  of one key, or a walk of everything under a prefix, with no `swath` process and no output files. A walk of a
  Cloudflare R2 bucket or a Vercel Blob store goes folder by folder, and one of an Azure hierarchical namespace
  directory by directory, as `swath list` lists them. `source.Open` takes an address (`s3://BUCKET`,
  `gs://BUCKET`, `az://ACCOUNT/CONTAINER`, `vercel://store_ID`) through the providers the program imports;
  each provider also has its own typed `Open`. Every answer carries its `Evidence`, and an error matches one of
  `reader/listing`'s classes with `errors.Is`, but for the context's own error and, from a walk, an error the
  program's callback returned or a panic the walk recovered. An `objfile` `Observer` on the context also
  receives a live source's requests
  ([The Go library](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/library.md)).
- **Inventories, totals and the command from Go.** `reader/view` answers the same pages, lookups and walks from
  a saved dataset (`view.Open`, `view.OpenDir`), and `Summarize` gives the totals under several prefixes,
  optionally split by storage class and by size band
  ([The inventory view](https://github.com/varveio/swath/blob/v0.5.0-rc.6/reader/README.md#the-inventory-view)).
  `reader/du` sums a walk's entries per key prefix by du's rules, and `reader/du/tree` draws the view
  `swath du` shows on a terminal, with columns of the program's own; `swath du` now draws its view with it, and
  what it prints is unchanged
  ([The du tally](https://github.com/varveio/swath/blob/v0.5.0-rc.6/reader/README.md#the-du-tally)).
  `command.Main` runs the whole command line in a child process the program dedicates to it, and `command.List`
  runs one `swath list` in the calling process from typed `ListOptions`. It returns a `ListResult` and, for a run
  that did not complete, an error: an output another run holds, a source not found or denied, refused options
  and a `ctx` that ended match `ErrOutputInUse`, `ErrSourceNotFound`, `ErrSourceDenied`, `ErrUsage` and the
  context's error with `errors.Is`, and any other failure, of the output for one, matches none of them
  ([Run a listing from Go](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/library.md#run-a-listing-from-go)).
  Every package named here is experimental.
- **A partial refresh from Go.** Package `refresh` (experimental) lists one directory of a saved local listing
  again and writes a new snapshot beside it. A read that went on past places it could not open, such as folders
  the system refuses, failed with `ErrIncompleteWalk` and wrote nothing. With `Request.AllowUnread` it is
  saved, and the manifest records each place's key and reason (`refreshed_ranges[].unread`), or past 1,000
  places their count alone; `Request.AllowOtherDevice` accepts only directories on another device, such as
  nested mounts. Without either option a refresh is refused as before. A listing written to a dataset records
  its own unread places the same way (`coverage.unread`). The inventory view proves nothing at or under a
  recorded place and answers as in a complete listing outside them, and `view.Inventory.Gaps` names the places
  that bear on a key or prefix. A manifest with a partial range is of `extensions.swath` version 2, which a
  reader of version 1 alone refuses; one without stays at version 1. `swath show` calls such a snapshot
  partial, and `swath du --from-dataset` of it says partial and exits 3
  ([Refresh a saved prefix](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/go/refresh-a-prefix.md),
  [Partial refreshed ranges](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/format/swath-metadata.md#partial-refreshed-ranges)).
- **Smaller changes.** `swath --version` prints a second line, the website's address
  (`https://varve.io/swath`), and so does `swath-s3check`; the first line is unchanged. The `swath du` table heads the newest time under a prefix `newest (ZONE)`, as the
  terminal view does, instead of `last_modified (ZONE)`. A dataset of a local tree has no `cuts.txt`, since
  `--seed-from` does not take a local source. GCS reads on Windows retry a connection the server reset
  ([#689](https://github.com/varveio/swath/pull/689)). A GCS redirect's error message leaves out the target's
  query, and the Azure SDK's log never sees an error answer's body, so a SAS echoed in one is not logged.
- **Install.** Two archives per target (`linux-amd64`, `linux-arm64`, `darwin-amd64`, `darwin-arm64`,
  `windows-amd64`, and `windows-arm64`, new in this release) with static binaries: `swath` holds the lister;
  `swath-tools` holds `swath-s3check` and `swath-replay`.
  Each set has its own third-party notices. The darwin binaries are signed with an Apple Developer ID and
  notarized, and the Windows binaries are Authenticode-signed by Varve Systems Ltd with a timestamp
  ([#420](https://github.com/varveio/swath/issues/420)), both new in this release: a macOS browser download
  runs without clearing its quarantine attribute, and Windows names the publisher. The release carries `SHA256SUMS`, keyless cosign signatures,
  one release-wide SPDX SBOM and build provenance; images `ghcr.io/varveio/swath:0.5.0-rc.6` and
  `ghcr.io/varveio/swath-replay:0.5.0-rc.6` for linux/amd64 and linux/arm64. The Homebrew tap
  (`brew install varveio/tap/swath`) is updated for final releases only and stays on 0.4.0 for this candidate.
  The image is built on distroless static for Debian 13. The repository is one Go module with no `replace`,
  so a Go program can require `github.com/varveio/swath`; `reader/` and `objfile/` are packages of it,
  versioned by the one tag
  ([Install](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/install.md)).

### Moving from 0.4.0

- **`--version` prints two lines**, the version and the website's address. A script that compared the whole
  output with one line reads the first line.
- **Release archives.** The `swath-VERSION-OS-ARCH` archive now holds `swath` alone.
  Download `swath-tools-VERSION-OS-ARCH` for `swath-s3check` and `swath-replay` (`.tar.gz`, or `.zip` on
  Windows). Each archive includes `LICENSE`, `NOTICE` and the notices for its commands. The images stay
  `ghcr.io/varveio/swath` and `ghcr.io/varveio/swath-replay`; `swath-s3check` has no image.
- **Local walks.** A directory that vanishes mid-walk no longer makes the listing incomplete. The report
  counts it in `vanished` and its subset `vanished_dirs`; the dataset records `coverage.vanished_dirs`.

- **Go programs that required `github.com/varveio/swath/reader` or `/objfile`** as modules of their own
  (0.4.0, 0.5.0-rc.1) require the one module and drop those requirements, or Go reports an ambiguous import:
  `go get github.com/varveio/swath@v0.5.0-rc.6 github.com/varveio/swath/reader@none github.com/varveio/swath/objfile@none`
  ([The Go library](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/library.md#require-the-library)).
- **Cloudflare R2.** The default listing changes to the folder walk, with its limits above. `swath resume` of
  a run started by an earlier version continues by key ranges, with a warning; `--s3-listing range` lists a
  new run that way, at the risk of missing keys. The stats `listing` and `listing_reason` and the warnings
  `tree_listing` and `range_listing_unordered` are new.
- **Azure Blob.** A signed credential that the Blob endpoint rejects ends the run at once (exit 1, cause
  `auth`); `--azure-assume-flat` no longer lists past it, nor lists as flat an account that a listing shows to
  be hierarchical. An interrupted run of such an account cannot be resumed.
- **`--all-versions` on an S3-compatible store** that marks two entries of a key latest stops (exit 1) where
  0.4.0 wrote the dataset.
- **`swath du` on a local tree** leads with the space on disk: its figures, the order of `--sort size` and the
  closing line change. Give `-A` for 0.4.0's figures. TSV and JSONL rows keep both figures under the same
  names, but their `primary`, the order with `--sort size`, `allocated_bytes` (now with directories' own
  blocks) and `allocated_bytes_missing` (now counting directories without blocks) change, and with
  `--metadata statx` an entry the filesystem answers without blocks counts as missing. The run report's
  `totals` gains `primary_reason`, and the `read` event of `swath du --from-dataset -v` gains `primary` and
  `primary_reason`
  ([du rows](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/output.md#du-rows)).
- **The `swath du` table** heads its time column `newest (ZONE)`, not `last_modified (ZONE)`. TSV and JSONL keep
  the field `max_last_modified`.
- **`swath show`** prints less without `-v`: a dataset's `storage` line no longer names the SeekParquet format,
  and an interrupted run's output no longer gives the journal version or the identity a resume must match. `-v`
  prints them, and the build that wrote the dataset, from the manifest's new optional
  `extensions.swath.written_by`
  ([`swath show`](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/commands/swath-show.md)).
- **The run report's diagnostics** gain `dir_opens` on Linux and macOS local walks, `entry_handles` on Windows
  with `--metadata links`, and the `end_check` counters on S3; like every diagnostic, they may change in any
  release ([Diagnostics](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/reference/run-report.md#diagnostics)).
- **S3-compatible stores.** A listing that 0.4.0 completed with exit 0 and keys missing now fails with exit 1,
  cause `omitted_keys`; a supervisor that resumes on exit 1 when `error.json` says so resumes it, and the resume
  checks again ([Exit codes](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/reference/exit-codes.md)).
- **Windows local listings.** A junction or a volume mount point is kind `symlink` with its target in
  `link_target`, where 0.4.0 listed it as `unknown`. Rows at the default tier now carry `allocated_bytes` and
  `inode`, and `swath du` leads with the space on disk. `--one-file-system`, which 0.4.0 refused there (exit 1),
  is accepted and recorded among a dataset's filters, though it compares no device or volume (below).
- **macOS `--one-file-system`** stops at a different volume even where its device number matches, so a scan of
  `/` no longer enters the Data volume through `/Users` or `/System/Volumes/Data`. Select a directory on Data as
  the root to list it.
- **Local walks.** A symbolic link swapped in for a directory during a walk counts in `unsafe_dirs`; the
  getdents engine counted it in `open_errors`.
- **Local datasets** have no `cuts.txt`, and `--seed-from` does not take a local source. `--overwrite` removes
  the `cuts.txt` an earlier version wrote.
- **Azure Blob with an `--include` that has a literal leading prefix.** The run lists only that prefix: the
  report's `invocation.narrowing` says `narrowed` where 0.4.0 said `provider_lists_root`, `invocation.source`
  and the manifest's source and `scope.prefix` name the prefix, and `output.rows_filtered` counts only the rows
  under it. A 0.4.0 dataset of such a run no longer seeds it (`--seed-from` refuses it, exit 2), and an
  interrupted 0.4.0 run must be finished with 0.4.0: `swath resume` refuses it (exit 2)
  ([What narrows the listing](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/filters.md#what-narrows-the-listing)).
- **Programs that read datasets.** `reader.Dataset.CheckSchema`, and `view.OpenDir`, which runs it, refuse a
  column whose annotation SeekParquet does not recognize, which 0.4.0 took for an unannotated one. No Swath
  writer writes such a column. Package `reader/du/tree` requires `golang.org/x/text`. `reader`'s opens use
  `reader.Limits()` for a manifest limit the caller leaves zero, so they open a dataset of many parts with long
  keys that SeekParquet's 64 MiB default refused; a program that opens a Swath dataset through SeekParquet
  directly passes `reader.Limits()`.
- **Programs that use SeekParquet through `reader.Dataset.SeekParquet()`.** Swath uses SeekParquet
  `go/v0.4.0`, so such a program follows the breaking changes of `go/v0.3.0` and `go/v0.4.0`: `Dataset.Page` and the
  named reductions (`Dataset.Aggregate`, `Dataset.AggregateRows`) are removed (a page is a `List` of one entry
  more, a count `PlanRows` and `Plan.Count`, a reduction `FoldRows`), a zero `FoldOptions.ValueBudgetBytes` is
  unlimited and a negative one refused, `Dataset.Columns` takes read statistics, the repetition and
  time-unit constants name their type, and a manifest entry is a `PartEntry` whose file (`Path`, `Bytes`,
  `SHA256`) is under `File`, where it was a `PartInfo`
  ([SeekParquet's changelog](https://github.com/varveio/seekparquet/blob/go/v0.4.0/go/CHANGELOG.md)). What
  Swath's commands and its reader packages answer is otherwise unchanged.

## Evidence

The release pipeline publishes a tag only after these gates pass
([Releasing swath](https://github.com/varveio/swath/blob/v0.5.0-rc.6/RELEASING.md#what-gates-a-release)); the
results are in the `ci.yml` run of the push to `main` at the tagged commit and in the tag's `release.yml` run.

- `ci.yml` on `main` at that exact commit (`go-full-gate`): `go vet` and the race tests of the module,
  in shards; the tests that must not run under the race detector, and SeekParquet
  conformance; the default tier on Linux ARM64 and in the macOS and Windows legs; cross-builds of the five
  targets; the replay fixture tier; both images built for two architectures and smoked offline; and the
  acceptance suite on the six targets
  ([testing](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/testing.md#go-jobs-per-push)).
- `release.yml` on the tag, from a cold cache: first, that the tag names a commit on `main` whose `go.mod`
  carries no `replace`, and that the repository holds no nested module under the root module's path, which the
  tag would not version. Then
  the race tests of the module, one leg per shard, every leg on linux/amd64; all the tests of
  `internal/inventory`, and all those of `internal/command`, in one process each; and one leg that builds the
  module as an outside project does (`go build ./...`, `go mod tidy -diff`), runs `go vet` and checks that
  every test runs in exactly one shard. The six targets are built once, each linux/amd64 binary's `--version` checked. Before any image
  tag exists, the `--version` of both pushed image digests is checked, the lister image is smoked (an anonymous
  listing of a small public S3 prefix over HTTPS into a dataset, read back with DuckDB from the manifest's part
  list, then resumed as a no-op), and the replay image serves that dataset. The release stays a draft until its
  own signatures and attestations verify against the published assets.
- The license gate that generates `THIRD_PARTY_NOTICES` fails the build on a linked module whose license is
  not recognized or not allowed, or when the targets link different modules
  ([license gate](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/testing.md#license-gate)).
- New in this release, the black-box acceptance suite
  ([`acceptance/`](https://github.com/varveio/swath/blob/v0.5.0-rc.6/acceptance/README.md)): a Go module of its
  own that runs the built `swath` and `swath-replay` as a user does, with no network and
  no credentials, and checks the datasets with a pinned DuckDB CLI, not with Swath. Its scenarios cover the
  command line and its errors, local trees with hostile names, listings served over the S3, GCS and Azure Blob
  APIs in exact byte order, filters, formats, totals and datasets, runs stopped by a deadline, killed or
  signaled and then resumed to the same parts as a run never stopped, a resume that reads back
  durable spill, a reader that closes the pipe early, and a 0.4.0 dataset read by `swath show`,
  `swath du --from-dataset` and `--seed-from` and replaced by `--overwrite`. `go-full-gate` requires it on
  linux-amd64, linux-arm64, darwin-arm64, darwin-amd64, windows-amd64 and windows-arm64, once against the 0.4.0
  `swath-replay` (on windows-arm64 the windows-amd64 one, emulated) and once against the commit's own; where behavior changed on purpose, each scenario keeps
  0.4.0's expectation beside the current one, and the published 0.4.0 archives are run against it whenever the
  suite changes
  ([acceptance suite](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/testing.md#acceptance-suite)).
- `internal/readbudget` pins the exact HTTP and metadata-request counts of the reader's operations over the S3,
  GCS and Azure Blob fakes. Its tables now also run `view.Inventory`'s `Page` and `Summarize` with their
  production settings, and every count was the same before and after the move to SeekParquet `go/v0.3.0`
  ([#696](https://github.com/varveio/swath/pull/696),
  [testing](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/testing.md#reader-benchmarks)).
- Measured runs, each with its build, date, machine and command, are in
  [measurements.md](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/measurements.md). None was
  taken on this tag. On the 0.4.0 release, one live listing of 1.09 billion S3 objects wrote a sorted inventory
  in 289 seconds at 1,024 workers on one 32-vCPU VM
  ([2026-11-17](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/measurements.md#a-billion-live-objects-on-the-040-release-against-032-sentinel-cogs-2026-11-17)),
  and another in 238 seconds at 2,048 workers on one 64-vCPU VM
  ([2026-11-17](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/measurements.md#the-same-bucket-on-64-vcpus-at-2048-workers-sentinel-cogs-2026-11-17)),
  one run each. Since 0.4.0, each on a build of its change's branch before the change merged: the space on disk
  that the Windows directory listing reports, against a call per file, on a GitHub Windows runner
  ([2026-11-25](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/measurements.md#space-on-disk-in-a-windows-directory-listing-2026-11-25));
  the macOS volume checks on a GitHub macOS runner, whose small synthetic run resolves no added cost
  ([2026-11-23](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/measurements.md#macos-volume-boundary-checks-2026-11-23));
  and descriptor-relative opens on synthetic trees on a shared host, which cost no more than opens by path
  ([2026-11-17](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/measurements.md#descriptor-relative-opens-2026-11-17)).
- **What has run against the real services**, recorded in measurements.md and summarized per source in
  [What has run against the real service](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/sources/README.md#what-has-run-against-the-real-service):
  anonymous listings of public S3 buckets, the billion-object runs included; 35 production listings of public
  S3 buckets with 0.4.0-rc.2, 50.6 billion objects in all, each writing its dataset to a GCS bucket with default
  credentials
  ([2026-11-13](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/measurements.md#spill-at-billion-scale-and-a-spill-cap-too-small-2026-11-13));
  anonymous listings of a public Azure Blob container of 1.84 million blobs; a private GCS bucket of 5.1
  million objects, listed by an earlier build; and, of S3-compatible stores, MinIO. New since 0.5.0-rc.1, each
  on a build of its change's branch: Cloudflare R2, where the folder walk listed 21 test shapes and 83,435
  keys exactly
  ([Cloudflare R2](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/sources/s3.md#cloudflare-r2)), after a first run by key ranges that showed R2's order and wrote a dataset to R2
  ([2026-11-27](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/measurements.md#cloudflare-r2-first-run-2026-11-27));
  an anonymous listing of a public Azure container with a hierarchical namespace, 1,041 entries exact
  ([2026-11-27](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/measurements.md#azure-hns-live-verification-2026-11-27));
  a private Vercel Blob store of 1,041 objects
  ([2026-11-27](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/measurements.md#vercel-blob-conformance-2026-11-27));
  and Backblaze B2, 107,516 keys by key ranges and a versions listing checked against B2's native API, recorded
  in the [provider notes](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/providers/s3.md#s3-compatible-stores),
  not in measurements.md. Versioned listings of seven
  small public S3 buckets and one GCS bucket were checked against an independent listing, as
  [Known limits](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/troubleshooting.md#known-limits)
  records; measurements.md has no record of those runs. New in this release, the end check of S3 listings ran
  against MinIO, where it stops the listing 0.4.0 completed with keys missing, and on AWS
  ([2026-11-25](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/measurements.md#the-end-check-of-s3-listings-2026-11-25)).
  The rest of what is new, the library's live sources included, has no run against the real service recorded
  in measurements.md; it is tested against fakes, emulators, replays and CI's Linux, macOS and Windows
  runners. Still not run against the real service: credential renewal during a run, on any service (S3's
  credential refresh is [#577](https://github.com/varveio/swath/issues/577)); Azure Blob with a SAS, Shared Key
  or Entra ID ([#346](https://github.com/varveio/swath/issues/346)); a service throttling a run
  ([not measured](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/internals/measurements.md#skipped-or-not-measured));
  and datasets written to AWS S3 and Azure Blob buckets.

## Limits and known issues

- **Experimental packages.** Every library package new in this release (`source` and its providers, `command`,
  `reader/listing`, `reader/view`, `reader/du` and `reader/du/tree`) is experimental: its API may change in any
  release. `view.OpenDir` opens a dataset with SeekParquet's default reader limits, which a dataset with very
  long keys can exceed ([#500](https://github.com/varveio/swath/issues/500)). `view.Open` checks the values
  it reads, not each part's schema: on a dataset a program opened without `Dataset.CheckSchema`, which
  `view.OpenDir` runs, `Summarize` can refuse a defect with another error class than the check's, or sum a
  column whose logical annotation alone is wrong
  ([The inventory view](https://github.com/varveio/swath/blob/v0.5.0-rc.6/reader/README.md#the-inventory-view)).
  `go install github.com/varveio/swath/cmd/swath@v0.5.0-rc.6`, and an outside program that imports the library
  by this version, have not been tried yet ([#567](https://github.com/varveio/swath/issues/567)); the release
  builds the command as an outside project does, from its own checkout.
- **Not listed:** S3 directory buckets, access points and Outposts, and GCS soft-deleted objects.
- **Resume:** only dataset runs of S3 (folder walks included), GCS, flat-namespace Azure Blob and Vercel Blob
  resume. A filesystem listing, an Azure hierarchical namespace, text output and `swath du` are run again.
- **Folder walks** hold a folder whole in memory (64 MiB for one, 256 MiB at once) and do not spill it to
  disk; the bounds cannot be set from the command line. They take no `--seed-from` and no `--all-versions`.
- **Backblaze B2:** no dataset output, recognized by the destination's host name only (`--s3-compat` does not
  apply to `-o`); a versions listing or a folder walk past a 1,024-byte key stops with B2's error.
- **Vercel Blob:** run against one private store; public stores and long-lived cursors are not verified, and
  OIDC is not supported. `swath resume` and the library's Vercel Blob source are checked only against a fake of
  the list API, not yet against a live store ([#802](https://github.com/varveio/swath/issues/802)).
- **S3-compatible stores:** versions listings (`--all-versions`) are not checked for a final page that ends
  early ([#265](https://github.com/varveio/swath/issues/265)). Before relying on a new store, compare one
  prefix's object count with an independent listing
  ([S3-compatible stores](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/sources/s3.md#s3-compatible-stores)).
- **Windows:** dataset runs and `swath resume` work as on Linux and macOS, on an output whose filesystem
  syncs directories (checked when the run starts). Power loss is safe on local NTFS; on ReFS or an SMB share
  a crash or kill is recovered, but a power loss may lose the latest part names. An `--overwrite` blocked by
  a file another program holds open fails naming that cause and is rolled back: the previous dataset stays
  readable and `swath resume DIR` installs the replacement later. If the rollback is blocked too, the
  directory holds no dataset until `swath resume DIR` finishes the replacement
  ([The output directory is refused](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/troubleshooting.md#the-output-directory-is-refused)).
  On a local tree the stat tier's space on disk can lag under a hard link's other names and for a file still
  being written; `uid` and `gid` are null at every tier; and `--one-file-system` compares no device or volume,
  so a DFS link or a share the server maps to another volume is walked.
- **macOS `swath du /`** counts the Data volume twice: the firmlinked directories such as `/Users` are the same
  directories as those under `/System/Volumes/Data`, and the walk enters them along both paths
  ([#676](https://github.com/varveio/swath/issues/676)). Opening Data now warns once with
  `firmlinks_counted_twice`, naming the cause and the commands to size each volume:
  `swath du -x /System/Volumes/Data` for Data and `swath du -x /` for the system volume. Excluding Data or
  stopping at it with `--one-file-system` does not warn.
- **macOS Gatekeeper.** A notarized command-line binary cannot carry its notarization ticket, so the first
  run of a browser download needs network access for Gatekeeper to check it with Apple. Releases up to
  0.4.0 are not signed and still need their quarantine attribute cleared.
- **Windows SmartScreen** may still warn about a downloaded `swath.exe` until the signing certificate has a
  download history: SmartScreen's reputation builds with downloads, whatever the signature.
- **Partial refreshes** are recorded by a local listing only, and the option that saves one is in the Go
  package, not in a `swath` command. The Windows tests of the partial refresh ran in CI's Windows legs, not on a
  separate Windows machine.
- **The rehearsal.** A candidate publishes no rolling image tags, so the step that moves `0.5` and `latest` to
  the verified digests, new since 0.4.0, first runs at 0.5.0.
- Archives are built for the six targets above only; images are linux only.
- Swath publishes the complete result of the live listing it performed. It is not a point-in-time snapshot
  of a bucket that changes during the run.
- The rest, and what has not been measured, is in
  [Known limits](https://github.com/varveio/swath/blob/v0.5.0-rc.6/docs/troubleshooting.md#known-limits).
