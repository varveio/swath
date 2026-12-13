# swath 0.6.0

<!-- Links are absolute and pinned to the tag: the release body does not resolve repository-relative links. -->

## User-facing changes

Swath lists object stores and filesystems in parallel: it shows where the space went, and saves a sorted
Parquet inventory you can query without listing again. 0.6.0 continues 0.5.0: the same commands and the same
dataset format, a 0.5.0 dataset reads as before, and the changes below. Most of them are in the Go library that
reads a saved inventory; the release archives are renamed.
[Start here](https://github.com/varveio/swath/blob/v0.6.0/docs/start-here.md); the documentation is also
at [varve.io/swath](https://varve.io/swath/).

- **Reads of a saved inventory are faster.** Swath reads datasets through SeekParquet `go/v0.5.0`: a key page's
  rows are scanned together, a value takes 8 bytes instead of 24 once decoded, and a fold whose keys earlier reads
  of the open inventory checked decodes no key page, so a repeated `Summarize` of an open inventory reads its
  values alone. On SeekParquet's benchmark of a generated 4,000,000-key listing, on one worker, a fold of one
  column over every row of an open dataset went from 11.9 to 4.2 ns per row with the new value storage, and from
  60 to 12 ns per row once its keys had been checked; a keys-only scan went from 61 to 52 ns per row
  ([SeekParquet's changelog](https://github.com/varveio/seekparquet/blob/go/v0.5.0/go/CHANGELOG.md)). An
  inventory's `Summarize` also counts a row in the group of the row before it without comparing storage-class
  names when the two rows hold the same class bytes, and places a size among a few bounds by counting them.
  No run of Swath measured these (Evidence).
- **An ordered, resumable read of a prefix from Go.** `view.Inventory.Scan` (experimental) returns the next
  entries at or under a prefix of an inventory, flat and in the dataset's key order (unsigned byte order of the raw
  keys), for a program that pages through every entry under a prefix without keeping state:
  `listing.ScanRequest` takes the prefix, `After` (the key to start after; a page's `Next` continues the scan) and
  `Limit`, and `AfterSubtree` starts past every key that begins with `After`, to skip a directory or prefix and
  everything under it. Each page is one seek to its start and `Limit` rows and one more, however far into the
  prefix it starts. The last page carries the places a walk of the prefix would hand on as `Unread`. `Walk` and
  `Page` are unchanged
  ([The inventory view](https://github.com/varveio/swath/blob/v0.6.0/reader/README.md#the-inventory-view)).
- **Walks of an inventory.** With `listing.WalkRequest.ConcurrentEmit` (experimental) an inventory's parallel walk
  calls `emit` from its scanning workers, several at a time, so a program can work on each batch in place instead of
  copying it out on one goroutine. Each batch is still valid only until its call returns. A live source and a walk
  of one worker ignore it. A fix: a walk whose `emit` returned `seekparquet.Stop` went on, in 0.5.0, to check the
  prefix and hand `emit` its unread places; it now stops, as it does for any other error `emit` returns.
- **Summaries that read less, or count more.** `listing.SummaryOptions.OmitNewest` (experimental) leaves every
  `Newest` nil, and an inventory's `Summarize` then counts a target's entries without reading their modification
  time, one column fewer; a target's own entry is still read whole. `listing.SummaryOptions.CountFolderMarkers`
  (experimental) fills `listing.Totals.FolderMarkers`, in a target's totals and in its groups: how many of the
  counted entries are folder markers, the empty objects that object-store tools write to make a folder appear, whose
  key ends in `/` and whose size is 0. A local inventory's count is 0. Both options are off by default (Limits).
- **A resume after a crash on ext4 `data=writeback` or XFS.** A file system that grows a file before its data
  reaches the disk can leave a crashed append to a dataset run's journal as zeros past its last whole record.
  0.5.0 read them as damage and refused the resume; Swath now reads them as a torn tail and cuts it on reopen, as
  many zeros as one append writes. More zeros than that, or a byte other than zero after them, is still refused.
  After an append to the journal or to the allocation log fails, Swath appends nothing more to it, so its torn
  bytes stay the tail a resume reads past
  ([Resume finds a lock or damaged state](https://github.com/varveio/swath/blob/v0.6.0/docs/troubleshooting.md#resume-finds-a-lock-or-damaged-state)).
- **Object-store listings.** The end check of an S3 listing no longer keeps asking without end when the keys at a
  scope's end are deleted as fast as it asks about them: once its tries run out it lists on past them. An S3
  listing answer whose elements nest more than 256 deep is refused as a malformed page and retried like one, where
  0.5.0's parser could exhaust its stack and end the process. And in a listing by key ranges, where a split takes
  the furthest folder of a sample whose page filled, the lower child, which holds every folder of its range, now
  halves on those folders instead of taking one folder per split. The run report's diagnostics count both new
  paths
  ([Diagnostics](https://github.com/varveio/swath/blob/v0.6.0/docs/reference/report-diagnostics.md#diagnostics)).
- **Built with Go 1.27.5 and `golang.org/x/net` 0.64.0**, which fix GO-2026-7037, GO-2026-7038, GO-2026-7039,
  GO-2026-7049, GO-2026-7051 and GO-2026-7052 (excessive allocation or CPU in `net/http` media type, multipart and
  IDNA handling). The other Go dependencies move to their current versions (the AWS SDK, OpenTelemetry, gRPC and
  others), except parquet-go (Limits).
- **Install.** Two archives per target (`linux_amd64`, `linux_arm64`, `darwin_amd64`, `darwin_arm64`,
  `windows_amd64` and `windows_arm64`) with static binaries, now named without the version and flat:
  `swath_OS_ARCH` holds the lister and `swath-tools_OS_ARCH` holds `swath-s3check` and `swath-replay`, each beside
  `LICENSE`, `NOTICE` and its own `THIRD_PARTY_NOTICES` at the archive's root (`.tar.gz`, or `.zip` on Windows).
  The darwin binaries are signed with an Apple Developer ID and notarized, and the Windows binaries are
  Authenticode-signed by Varve Systems Ltd with a timestamp. The release carries `SHA256SUMS`, keyless cosign
  signatures, one release-wide SPDX SBOM (`swath.spdx.json`) and build provenance; images
  `ghcr.io/varveio/swath:0.6.0` and `ghcr.io/varveio/swath-replay:0.6.0` for linux/amd64 and linux/arm64, which
  `0.6` and `latest` also name. The Homebrew tap (`brew install varveio/tap/swath`) is updated by hand after the
  release and stays on 0.5.0 until then. The repository is one Go module with no `replace`, so a Go program can
  require `github.com/varveio/swath`
  ([Releasing swath](https://github.com/varveio/swath/blob/v0.6.0/RELEASING.md#what-the-pipeline-produces)).

### Moving from 0.5.0

- **Release archives.** `swath_linux_amd64.tar.gz` replaces `swath-0.5.0-linux-amd64.tar.gz`, and likewise for
  every target and for `swath-tools`; the SBOM is `swath.spdx.json`, not `swath-0.5.0.spdx.json`. An archive
  extracts its files at its root, not into a `swath-VERSION-OS-ARCH` directory. A script that downloads by the
  versioned name or reads the versioned directory changes. Releases 0.5.0 and earlier keep their names. The images
  are unchanged.
- **Programs that walk an inventory** and return `seekparquet.Stop` from `emit` receive no batch of unread places
  after it, and a walk of a local prefix no longer checks whether the directory is missing once `emit` has failed.
  `Walk` still returns the error `emit` returned.
- **Programs that use SeekParquet through `reader.Dataset.SeekParquet()`.** Swath uses SeekParquet `go/v0.5.0`,
  whose exported API is unchanged. `ColumnView.Int64` and `Uint64` on an INT32 column read its number
  sign-extended on every page, where on a dictionary-encoded page they read its 32 bits zero-extended, and a
  manifest in which some entry lacks key bounds has a sliced entry on one key page checked against the key pages
  around it ([SeekParquet's changelog](https://github.com/varveio/seekparquet/blob/go/v0.5.0/go/CHANGELOG.md)).
  Swath writes key bounds for every part.
- **The run report's diagnostics** gain `structure.lower_complete` and `end_check.raced_gone_followed`; like every
  diagnostic, they may change in any release.

## Evidence

The release pipeline publishes a tag only after these gates pass
([Releasing swath](https://github.com/varveio/swath/blob/v0.6.0/RELEASING.md#what-gates-a-release)); the
results are in the `ci.yml` run of the push to `main` at the tagged commit and in the tag's `release.yml` run.

- `ci.yml` on `main` at that exact commit (`go-full-gate`): `go vet` and the race tests of the module,
  in shards; the tests that must not run under the race detector, and SeekParquet
  conformance; the default tier on Linux ARM64 and in the macOS and Windows legs; cross-builds of the six
  targets; the replay fixture tier; both images built for two architectures and smoked offline; and the
  acceptance suite on the six targets, once against the 0.4.0 `swath-replay` and once against the commit's own
  ([testing](https://github.com/varveio/swath/blob/v0.6.0/docs/internals/testing.md#go-jobs-per-push)).
- `release.yml` on the tag, from a cold cache: first, that the tag names a commit on `main` whose `go.mod`
  carries no `replace`, and that the repository holds no nested module under the root module's path, which the
  tag would not version. Then
  the race tests of the module, one leg per shard, every leg on linux/amd64; all the tests of
  `internal/inventory`, and all those of `internal/command`, in one process each; and one leg that builds the
  module as an outside project does (`go build ./...`, `go mod tidy -diff`), runs `go vet` and checks that
  every test runs in exactly one shard. The six targets are built once, each linux/amd64 binary's `--version`
  checked. Before any image tag exists, the `--version` of both pushed image digests is checked, the lister image
  is smoked (an anonymous listing of a small public S3 prefix over HTTPS into a dataset, read back with DuckDB from
  the manifest's part list, then resumed as a no-op), and the replay image serves that dataset. The release stays a
  draft until its own signatures and attestations verify against the published assets.
- The license gate that generates `THIRD_PARTY_NOTICES` fails the build on a linked module whose license is
  not recognized or not allowed, or when the targets link different modules
  ([license gate](https://github.com/varveio/swath/blob/v0.6.0/docs/internals/testing.md#license-gate)).
- SeekParquet `go/v0.5.0` passed its conformance suite, 0.1.0-draft.7, with 2,120 cases passed, none failed and
  one skipped ([SeekParquet's changelog](https://github.com/varveio/seekparquet/blob/go/v0.5.0/go/CHANGELOG.md)),
  and `ci.yml` runs that suite against the version Swath builds with
  ([SeekParquet conformance](https://github.com/varveio/swath/blob/v0.6.0/docs/internals/testing.md#seekparquet-conformance)).
  `internal/readbudget`, which pins the exact HTTP and metadata-request counts of the reader's operations over
  the S3, GCS and Azure Blob fakes, `view.Inventory`'s `Page` and `Summarize` among them, is unchanged since
  0.5.0 and passes on SeekParquet `go/v0.5.0`
  ([testing](https://github.com/varveio/swath/blob/v0.6.0/docs/internals/testing.md#reader-benchmarks)).
- Each change comes with its tests in the module: which columns `Summarize` reads with `OmitNewest` and with
  `CountFolderMarkers`; that no call of a concurrent `emit` comes after `Walk` returns and that the walk returns
  the first error; `Scan`'s pages against a walk of the same prefix; the journal's zero-filled tail and the refusal
  of an append after a failure (`TestZeroFilledTail`, `TestNoAppendAfterFailure`,
  `TestAllocationsStopAfterFailure`); the end check against witnesses that keep vanishing and the halving lower
  child (`TestEndCheckWitnessesKeepVanishing`, `TestCappedSampleLowerChildHalves`); and the parser's depth limit
  (`TestSkipDepth`), whose fuzz oracles accept that refusal only for a document that nests that deep.
- Measured runs, each with its build, date, machine and command, are in
  [measurements.md](https://github.com/varveio/swath/blob/v0.6.0/docs/internals/measurements.md). None was
  taken on this tag, and none since 0.5.0 measures the reader changes: the figures above are SeekParquet's
  benchmark of its own module. New since 0.5.0, `swath-s3check` ran against SILO `RELEASE.2026-12-07T07-00-00Z`
  and SeaweedFS 4.57, each conforming on 23 of its 26 checks
  ([2026-12-08](https://github.com/varveio/swath/blob/v0.6.0/docs/internals/measurements.md#s3-compatible-store-conformance-swath-s3check-2026-11-30),
  [S3 listing check results](https://github.com/varveio/swath/blob/v0.6.0/docs/sources/s3-compatible.md)).
- **What has run against the real services** is summarized per source in
  [What has run against the real service](https://github.com/varveio/swath/blob/v0.6.0/docs/measurements/provider-runs.md#what-has-run-against-the-real-service).
  Nothing new in this release has run against a real service: the reader changes read saved datasets, and the
  fixes are tested against fakes and CI's Linux, macOS and Windows runners.

## Limits and known issues

- **Experimental packages.** Every library package (`source` and its providers, `command`, `refresh`,
  `reader/listing`, `reader/view`, `reader/du` and `reader/du/tree`), and every option new in this release, is
  experimental: its API may change in any release.
- **A walk has no order.** The listing contract promises none for `Walk`: batches come in no order, and with
  `ConcurrentEmit` several at once. After a concurrent `emit` returns an error the walk calls it no more, though
  calls already under way, or starting at that moment, still run; a panic in a concurrent `emit` is on a goroutine
  of the walk, where the program cannot recover it. `Scan` is the ordered read
  ([The listing contract](https://github.com/varveio/swath/blob/v0.6.0/reader/README.md#the-listing-contract)).
- **`OmitNewest`** reads no modification time, so a fault in that column goes unseen.
- **`CountFolderMarkers`** makes an object inventory's `Summarize` decode the keys under its subtree targets as
  values, also where earlier reads checked their order and the fold would read none, so the option is off by
  default.
- **parquet-go stays at 0.33.0.** 0.33.1 changes the bytes the Parquet writer produces, which the frozen digests of
  `TestFooterOnlyChange` pin, so it was left out of the dependency update.
- **The install pages** still show 0.5.0 and its versioned archive names; they move to 0.6.0 after it is published.
  No release candidate rehearsed the renamed archives.
- **Unchanged since 0.5.0:** S3 directory buckets, access points and Outposts and GCS soft-deleted objects are not
  listed; only dataset runs of S3, GCS, flat-namespace Azure Blob and Vercel Blob resume; folder walks hold a folder
  whole in memory; Backblaze B2 takes no dataset output; versions listings of S3-compatible stores are not checked
  for a final page that ends early ([#265](https://github.com/varveio/swath/issues/265)); and `swath du /` on macOS
  counts the Data volume twice ([#676](https://github.com/varveio/swath/issues/676)).
- Archives are built for the six targets above only; images are linux only.
- Swath publishes the complete result of the live listing it performed. It is not a point-in-time snapshot
  of a bucket that changes during the run.
- The rest, and what has not been measured, is in
  [Known limits](https://github.com/varveio/swath/blob/v0.6.0/docs/guide/known-limits.md).
