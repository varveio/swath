# Known limits

These limits apply to this build. If a listing has already stopped, start with its message in
[Troubleshoot a listing](../troubleshooting.md).

## Recovery after a power loss

Recovery relies on file and directory syncs, as provided by ext4, XFS and APFS. The tests kill
processes on a running kernel. Power loss and kernel crashes remain untested.
[Durability and resume](../internals/durability.md#the-journal).

## Windows dataset destinations

Use local NTFS for journaled output or its work directory. Swath checks directory syncs at startup.
ReFS or SMB may accept a sync yet lose recent part names after power loss.

Windows CI covers process crashes and kills. Performance measurements cover small filesystem tests.
[Windows durability](../internals/durability.md#the-journal) and
[Windows measurements](../internals/measurements.md#links-tier-on-a-windows-held-directory-2026-11-30).

## macOS filesystems

APFS requires UTF-8 names. A listing there cannot exercise names with invalid UTF-8 bytes. macOS CI and
small local-tree measurements cover particular setups. Measure your own tree before estimating runtime.
[Local-tree measurements](../internals/measurements.md#spill-read-handles-on-local-trees-2026-11-11).

## The source changes during listing

Swath records each observed key once, or each version in a versions listing. Different parts of the
result can describe different moments. For a single instant on a filesystem, list a read-only snapshot
supplied by the filesystem. [What a listing covers](../results.md#observation-time).

## Large historical version listings

Independent serial checks covered seven public S3 buckets and one GCS bucket, up to 40,000 versions.
They included pages of 1 to 1,000 entries and interrupted and resumed runs. Larger versioned buckets
remain unmeasured.
[Version listing qualifications](../sources/README.md#what-has-run-against-the-real-service).

## An Azure seed contains a long name

Azure Blob allows names up to 3,072 bytes in the dataset. If the seed uses a page boundary longer than
1,024 bytes, the seeded listing fails. A resume meets the same boundary. Start a fresh listing without
`--seed-from`. [Azure Blob](../sources/azure.md#limits-and-known-differences).

## A stale seed and a small spill cap

If part of the keyspace grew substantially, a seeded listing can crawl or time out. At 2,048 workers
this happened with spill caps below 6 MiB. Runs with at least 22 MiB completed with identical keys.

At 64 workers, fake-store runs on 44–131 million keys with a fixed cap returned identical keys at close
to the rate expected with 64 workers. That comparison has no default-cap measurement. Give spill more
disk or budget, use fewer workers, or omit the seed.
[Seeded frontier measurements](../internals/measurements.md#the-seeded-frontier-window) and
[64-worker runs](../internals/measurements.md#warm-start-from-the-previous-dataset---seed-from).

## Resuming with durable spill above 593 million keys

Kill-and-resume tests used production key lists served by a fake with 50 ms page latency. The largest
had 593 million keys. Recovery above that size remains unmeasured.
[Durable spill measurements](../internals/measurements.md#durable-spill-slots).

## S3 credentials expire during upload

Tests cover renewal ahead of expiry against fakes. Live AWS renewal is unverified. If S3 rejects a
destination upload because the credentials have expired, the upload fails. Check credential validity
and clock skew before resuming. [S3 authentication](../sources/s3.md#authentication-and-permissions).

## A folder walk runs out of room

S3 folder walks (the default on Cloudflare R2) and Vercel Blob stage a whole folder in memory. The
default limits are 64 MiB per folder and 256 MiB across active folders. Use fewer workers for the
combined limit.

For one oversized folder, list its subfolders separately if they cover the keys you need. Folder walks
can resume a dataset run, but cannot use a seed or list historical versions.
[Cloudflare R2](../sources/s3.md#cloudflare-r2) and
[Vercel Blob](../sources/vercel.md#limits-and-known-differences).

## Azure hierarchical namespaces

Swath lists these containers directory by directory. An interrupted run starts over. Historical
versions, seeds and the range-listing options `--sequential`, `--max-keys` and `--trace` are
unavailable. [Azure Blob](../sources/azure.md).

## Backblaze B2 long keys and destinations

If a versions or folder-walk page ends on a 1,024-byte key, B2 refuses the next request. For current
objects, use key ranges. Save the dataset locally or to another supported destination.
[Backblaze B2](../sources/s3.md#backblaze-b2).

## Vercel Blob authentication and service checks

Authentication requires a store token. OIDC is unavailable.

One private store supplied the live checks. Public stores, long-lived cursors, page order across
cursors, overwrite timestamps, live lookup and live resume remain unverified.
[Vercel Blob measurements](../internals/measurements.md#vercel-blob-conformance-2026-11-27).

## Memory beyond the sort buffer

Request pages, directory reads, encoders and the Go runtime use memory beyond `--sort-buffer`. Check
peak resident memory on a representative prefix before sizing a larger run.
[Size a run](../size-a-run.md#memory).

## Estimating a multi-billion-object run

One live benchmark listed 1.09 billion objects at 256 and 1,024 workers before release and at 1,024 and
2,048 on 0.4.0. A separate set of 35 completed public-bucket listings totaled 50.6 billion objects. For
an estimate, measure your own prefix with the intended disk and output mode.
[Benchmark scope](../internals/measurements.md#known-gaps) and
[production runs](../internals/measurements.md#spill-at-billion-scale-and-a-spill-cap-too-small-2026-11-13).
