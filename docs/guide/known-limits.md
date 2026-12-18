# Known limits

These limits apply to this build. If a listing has already stopped, start with its message in
[Troubleshoot a listing](../troubleshooting.md).

<a id="recovery-after-a-power-loss"></a>

## The machine loses power during a listing

Recovery relies on file and directory syncs, as provided by ext4, XFS and APFS. The tests kill
processes on a running kernel. Power loss and kernel crashes remain untested.
[Durability and resume](../internals/durability.md#the-journal).

<a id="windows-dataset-destinations"></a>

## You write a dataset on Windows

Use local NTFS for journaled output or its work directory. Swath checks directory syncs at startup.
ReFS or SMB may accept a sync yet lose recent part names after power loss.

Windows CI covers process crashes and kills. Listing performance has been measured only for one synthetic directory. [Windows durability](../internals/durability.md#the-journal) and [stat and links measurements](../measurements/local-runs.md#windows).

<a id="macos-filesystems"></a>

## You list a directory on macOS

APFS requires UTF-8 names. A listing there cannot exercise names with invalid UTF-8 bytes. macOS CI runs the test suite. The [spill comparison](../internals/measurements.md#spill-read-handles-on-local-trees-2026-11-11) and [warm-cache volume check](../measurements/local-runs.md#macos) cover individual runs. Large trees and network filesystems lack systematic benchmarks.

## The source changes during listing

Swath records each observed key once, or each version in a versions listing. Different parts of the
result can describe different moments. For a single instant on a filesystem, list a read-only snapshot
supplied by the filesystem. [What a listing covers](../results.md#observation-time).

<a id="large-historical-version-listings"></a>

## You list more than 40,000 historical versions

Independent serial checks covered seven public S3 buckets and one GCS bucket, up to 40,000 versions.
They included pages of 1 to 1,000 entries and interrupted and resumed runs. Larger versioned buckets
remain unmeasured.
[Version listing qualifications](../measurements/provider-runs.md#what-has-run-against-the-real-service).

## An Azure seed contains a long name

Azure allows 1,024 UTF-16 code units, up to 3,072 UTF-8 bytes. If a seed's key pages end at a name longer than
1,024 bytes, the seeded listing fails. A resume meets the same boundary. Start a fresh listing without
`--seed-from`. [Azure Blob](../sources/azure.md#limits-and-known-differences).

<a id="a-stale-seed-and-a-small-spill-cap"></a>

## You use a stale seed with a small spill cap

If part of the keyspace grew substantially, a seeded listing can crawl or time out. At 2,048 workers
this happened with spill caps below 6 MiB. Runs with at least 22 MiB completed with identical keys.

In the `stale4` fake-store test (2026-11-07, `fe7347e7`), ten lists of 44M to 131M keys were listed cold.
Each key in the 40–45 % band was then replaced with ten keys. With the stale dataset as seed and 64 workers,
all results matched the grown key lists byte for byte. Listing times were 1.11–1.15x the
64-worker ideal. The record does not give the spill cap for that comparison. Give spill more
disk or budget, use fewer workers, or omit the seed.
[Seeded frontier measurements](../internals/measurements.md#the-seeded-frontier-window) and
[64-worker runs](../internals/measurements.md#warm-start-from-the-previous-dataset---seed-from).
Tracked in [#576](https://github.com/varveio/swath/issues/576).

<a id="resuming-with-durable-spill-above-593-million-keys"></a>

## You resume with durable spill above 593 million keys

At `bd2c0509`, a fake S3 served 28 production key lists of 160 to 593 million keys at 50 ms per page. Runs
used 2,048 workers, sorted Parquet, a 150 GB local disk and the default spill cap. After SIGKILL at 25 s
and at 50 s, all 56 resumes reproduced the uninterrupted keys. Recovery above 593 million keys, including
a billion-key run, remains unmeasured.
[Durable spill measurements](../internals/measurements.md#durable-spill-slots).
Tracked in [#513](https://github.com/varveio/swath/issues/513).

## S3 credentials expire during upload

Tests cover renewal ahead of expiry against fakes. Live AWS renewal is unverified. If S3 rejects a
destination upload because the credentials have expired, Swath ends the attempt without retrying with
fresh credentials. Check for early revocation and clock skew before resuming.
[S3 authentication](../sources/s3.md#authentication-and-permissions).
Tracked in [#577](https://github.com/varveio/swath/issues/577).

## A folder walk runs out of room

S3 folder walks (the default on Cloudflare R2) and Vercel Blob stage a whole folder in memory without
spilling it to disk. The
default limits are 64 MiB per folder and 256 MiB across active folders. Use fewer workers for the
combined limit.

For one oversized folder, list its subfolders separately if they cover the keys you need. Folder walks
can resume a dataset run, but cannot use a seed or list historical versions.
[Cloudflare R2](../sources/s3-endpoints.md#cloudflare-r2) and
[Vercel Blob](../sources/vercel.md#limits-and-known-differences).

<a id="azure-hierarchical-namespaces"></a>

## The Azure account uses a hierarchical namespace

Swath lists these containers directory by directory. An interrupted run starts over. Historical
versions, seeds and the range-listing options `--sequential`, `--max-keys` and `--trace` are
unavailable. [Azure Blob](../sources/azure.md).

<a id="backblaze-b2-long-keys-and-destinations"></a>

## You list long keys on Backblaze B2 or use it as a destination

If a versions or folder-walk page ends on a 1,024-byte key, B2 refuses the next request. For current
objects, use key ranges. Swath refuses B2 dataset destinations because B2 lacks the conditional write
required to commit. Save locally or to another supported destination.
[Backblaze B2](../sources/s3-endpoints.md#backblaze-b2).

<a id="vercel-blob-authentication-and-service-checks"></a>

## You list a Vercel Blob store

Authentication requires a store token. OIDC is unavailable.

One private store supplied the live checks. Public stores, long-lived cursors, page order across
cursors, overwrite timestamps, live lookup and live resume remain unverified.
[Vercel Blob measurements](../internals/measurements.md#vercel-blob-conformance-2026-11-27).

<a id="memory-beyond-the-sort-buffer"></a>

## Memory use exceeds the sort buffer

Request pages, directory reads, encoders and the Go runtime use memory beyond `--sort-buffer`. Check
peak resident memory on a representative prefix before sizing a larger run.
[Size a run](tune-a-run.md#memory).

<a id="estimating-a-multi-billion-object-run"></a>

## You need to estimate a multi-billion-object run

On 2026-12-18 Swath 0.6.0 wrote sorted Parquet inventories of five public S3 buckets of 0.70 to 10.29 billion
objects to a local disk, one run each, on a 64-vCPU VM at 2,048 workers. On sentinel-cogs (1.09 billion objects),
Swath 0.4.0 took longer to write zstd TSV than sorted Parquet. Other machine sizes and output modes have no runs this large on 0.6.0. For an
estimate, measure your own prefix with the intended disk and output mode.
[Memory, spill and disk from those runs](../measurements/listing-runs.md#sizing-a-large-run) and
[earlier production listings](../internals/measurements.md#spill-at-billion-scale-and-a-spill-cap-too-small-2026-11-13).
