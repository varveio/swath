# List every version

Save historical entries as well as current objects. Use this mode to account for overwritten or deleted content that a current-object listing cannot see.

## Before you begin

Choose a general-purpose S3 bucket listed by key ranges, a GCS bucket or a flat-namespace Azure Blob container. On S3, grant `s3:ListBucketVersions`. With only `s3:ListBucket`, S3 answers 403 and Swath fails without falling back to current objects. On GCS grant `storage.objects.list`. On Azure use an identity with list permission, a SAS with `l`, or anonymous access on a public container.

An Azure hierarchical namespace, an S3 folder walk (including the default on Cloudflare R2), Vercel Blob and local directories refuse `--all-versions` (exit 2). S3 directory buckets remain refused. A resume keeps the original version mode. Choose a new output directory to change it.

## 1. Request version rows

The listing reads metadata throughout the prefix and writes a new local dataset. LIST requests are billable to the owner or requester under the bucket's billing policy. Each historical entry takes space on a page, so history can multiply the number of pages. One worker pages through a single key's history while the other ranges proceed.

<!-- TestDocsBucketPages executes the bounded examples against local fixtures. -->
<!-- list-versions:begin -->
```sh
swath list s3://bkt/ai/ --all-versions -o history --no-stats
```
<!-- list-versions:end -->

On S3 this uses ListObjectVersions and includes delete markers. Use the same option on a `gs://` source for live and noncurrent generations (`versions=true`), or on `az://` for current blobs, previous versions, snapshots and soft-deleted blobs. Azure uses the same listing operation and the account's available format, including Arrow where supported. GCS lists generations with the ordinary list permission and request class.

## 2. Identify the current objects

Use `is_latest AND NOT is_delete_marker` on S3 and `is_latest` on GCS or Azure. An S3 delete marker has null size and ETag, and never matches a size filter. The literal version ID `"null"` is a real ID. Filtering can remove the latest entry entirely. Preserve the per-row flags.

After filtering, the report counts surviving names and live versions separately. Here the only name in the S3 prefix has been deleted. Read the attempt's counts after the run.

<!-- versions-result:begin -->
```console
$ jq -c '.output | {versions,delete_markers,distinct_keys,live_objects}' history/run.json
{"versions":1,"delete_markers":1,"distinct_keys":1,"live_objects":0}
```
<!-- versions-result:end -->

## Check it worked

One earlier version and the latest delete marker account for two emitted rows. To check the difference, list the same prefix in current-object mode. This makes a second set of listing requests and writes a separate dataset.

<!-- current-objects:begin -->
```console
$ swath list s3://bkt/ai/ -o current --no-stats
stderr> swath: warning: no key starts with "ai/"
```
<!-- current-objects:end -->

<!-- current-result:begin -->
```console
$ jq '.output.rows_committed' current/run.json
0
```
<!-- current-result:end -->

Both runs completed. These counts belong to this attempt. On GCS and Azure, `versions` includes `noncurrent`. On Azure every previous version, snapshot or soft-deleted row that is not latest counts as noncurrent. Inspect coverage before treating the counts as totals for the source. [Run report](reference/run-report.md)

## Next

[Read version columns and physical ordering](dataset.md#keys-and-order) or [query the saved rows](query.md).

## To move: docs/format/key-order.md

Keys ascend. A key's rows stay consecutive. On S3, versions and delete markers interleave newest first. Equal second-resolution modification times cannot reconstruct that order. In an unfiltered complete group, only the first row may be latest. A marker there means the object was deleted. A later latest flag stops the run (exit 1, cause `protocol`, unresumable; list again). On a detected Backblaze B2 endpoint or with `--s3-compat b2`, Swath repairs the ordering and latest flags. [B2 adaptation](sources/s3.md#backblaze-b2)

On GCS generations ascend. The last is live only when `deleted_at` is null and there may be no live generation. On Azure the service orders a name's versions and snapshots by time, oldest first, current blob last. A deleted versioned blob may have only previous versions. A soft-deleted blob may have only `is_deleted` rows. Read the flag on every surviving row after filtering.

Part size, row cap and part interval take effect at the next distinct key. One long history can take a part past any of those thresholds, including the time interval. Part bounds stay disjoint and a resume never relists half a group.

## To move: docs/format/schemas.md

Text rows preserve S3 `version_id`, `is_latest`, `is_delete_marker`; GCS `generation`, `is_latest`, `deleted_at`; Azure `version_id`, `is_latest`, `snapshot`, `is_deleted`, `deleted_at`, `remaining_retention_days`. The terminal table includes version ID (empty for an Azure snapshot), latest state and, on S3, delete-marker state in wire order.

## To move: docs/measurements/provider-runs.md

The earlier manual reports about 1.85 times the time per request for S3 versions relative to ListObjectsV2 at the median of its measurements, and slow time to first byte for pages of old versions. It gives no command, host, dates or per-run timings for that ratio. It also cites Microsoft's recommendation of fewer than 1,000 versions per blob for listing performance. [Original comparison and qualifications](https://github.com/varveio/swath/blob/d8a46a856b160d9bbe8cb92e6ffc236f827e5665/docs/all-versions.md)

## To move: docs/reference/run-report.md

After filters, `output.versions` plus `output.delete_markers` accounts for the emitted S3 rows this attempt. On GCS and Azure Blob, `output.noncurrent` is included in `output.versions`. On Azure this includes previous versions, snapshots and soft-deleted rows that are not latest. `output.distinct_keys` counts the surviving names. `output.live_objects` counts the live objects among the surviving rows. A resumed attempt can commit parts containing earlier observations.
