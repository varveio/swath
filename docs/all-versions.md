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

On Amazon S3, `ListObjectVersions` is slower per page than `ListObjectsV2`, even on buckets with no noncurrent versions or delete markers (about 1.85 times the median request time in Swath's small-bucket probes; GCS `versions=true` matched current-object requests). [Provider qualifications](measurements/provider-runs.md#amazon-s3-and-google-cloud-storage). On large S3 buckets, `ListObjectVersions` can also trigger S3 throttling at lower request rates than current-object listings; if you see sustained `503 SlowDown` answers, cap `--request-rate` or lower `--workers`. [Tune a listing](guide/tune-a-run.md#throttling).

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

Both runs completed. Check the saved coverage before treating this attempt’s counts as totals for the source. [Interpret the version counters](reference/run-report.md#output).

## Next

[Read version columns and physical ordering](format/key-order.md#keys-and-order) or [query the saved rows](query.md).
