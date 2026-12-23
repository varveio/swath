# S3-compatible endpoints

<a id="s3-compatible-stores"></a>

Use `s3://BUCKET[/PREFIX]` with your store's endpoint URL, access keys and signing region. Provider settings: [Cloudflare R2](#cloudflare-r2), [Backblaze B2](#backblaze-b2), [Wasabi](#wasabi), [DigitalOcean Spaces](#digitalocean-spaces), [Tigris](#tigris), [MinIO](#minio), [TrueNAS](#truenas) or [Apache Ozone](#apache-ozone).
Swath uses the [AWS credential chain](s3.md#authentication-and-permissions). Set `ENDPOINT` to
the service base (`http://127.0.0.1:9000` for local MinIO) and `REGION` to a region
it accepts. Replace `bkt` with your bucket. This reads metadata under `logs/`, sends listing
requests the store may bill to the bucket owner and saves the names for anyone with access to
the new local `inventory` directory.

<!-- endpoint-prefix:begin -->
```sh
swath list s3://bkt/logs/ --endpoint-url "$ENDPOINT" --s3-region "$REGION" -o inventory
```
<!-- endpoint-prefix:end -->

**Routing.** Without the flag, Swath checks `AWS_ENDPOINT_URL_S3`, `AWS_ENDPOINT_URL`, then the
profile's `endpoint_url`, its `services` section first, unless `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS`
(if unset, the profile's `ignore_configured_endpoint_urls`) is `true`.
Custom endpoints default to path-style
(`https://host/BUCKET`). Choose `--no-s3-path-style` for virtual-host addressing or
`--s3-path-style` to use paths on AWS. Access keys sign with SigV4 for the selected region.

[Proxy and TLS settings](../reference/store-connections.md#endpoints-and-tls) and [GCS XML bearer-token authentication](gcs.md#options-for-this-source).

**Listing mode.** `--s3-compat auto` recognizes R2 and B2 hostnames and otherwise selects
`s3`. Use `r2` or `b2` only for that store, behind a custom domain or proxy: `b2`
drops a token check Tigris needs.
`--s3-listing auto` chooses folders for R2 and key ranges elsewhere. The source statistics
record `listing` and `listing_reason`. Range listing relies on byte order and continuation
tokens. Detectable omissions stop the run (exit 1, cause `protocol` or `omitted_keys`).
[Diagnose a listing failure](../guide/troubleshoot-a-run.md#the-listing-stopped-with-protocol-omitted_keys-or-folder_limit).

## Cloudflare R2

With `CLOUDFLARE_ACCOUNT_ID` set, use `r2://BUCKET[/PREFIX]`. For a jurisdiction's
bucket, add `--endpoint-url https://ACCOUNT_ID.eu.r2.cloudflarestorage.com`. By default,
R2 stores canonically equivalent spellings of a name as one object. R2's listing order differs
from byte order. Swath announces its folder walk on stderr. End the prefix in `/`: a partial
prefix or a folder with both Unicode spellings can stop with `protocol`, naming the folder.
[Cloudflare's Unicode behavior](https://developers.cloudflare.com/r2/reference/unicode-interoperability/).

Each folder is a sequential chain of requests, so a flat bucket lists slowly.
Swath buffers 64 MiB per folder (roughly 190,000 objects with 40-byte keys, fewer for longer
keys) and 256 MiB across active folders. Exceeding either
stops with `folder_limit`. List subfolders separately, or reduce `--workers` for a total-limit
failure. Other stores using `--s3-listing tree` share these limits.

Folder walks refuse `--all-versions`, `--seed-from` and range-only diagnostic controls such as
`--sequential` and `--max-keys` (exit 2). `--trace` stops with exit 1. R2 keeps no versions. Ordinary list
refuses `--s3-listing range` there. Diagnostic list permits it, warning
that it can silently miss keys.

Resume keeps saved parts, rereads the path to the last saved key and revisits earlier folders
whose names admit another Unicode spelling (including `Kunden/`, `café/` and Hangul syllables).
Where most folder names have one, a resume can cost about a fresh listing's requests.
[R2 run conditions and resume coverage](../measurements/provider-runs.md#s3-compatible-stores).

## Backblaze B2

Use `b2://BUCKET[/PREFIX]`. Without `--s3-region`, Swath sends Backblaze your
application key and secret to find the region. Current objects use key ranges.
Swath reorders B2's version and delete-marker entries and clears a spurious latest marker on
continuation. A same-key version and delete marker in one millisecond stop the listing
with an invalid-page error.
B2 refuses its own continuation after a 1,024-byte key; Swath continues from a shorter bound, or
stops if over a page share it.
[B2 findings](../measurements/s3-b2.md) · [How Swath adapts](../internals/providers/s3.md#s3-compatible-stores).

## Wasabi

Use `https://s3.REGION.wasabisys.com`, the bucket's region and no compatibility flag.
On a 301 error, correct `--endpoint-url`, not `--s3-region`.
[Wasabi findings](../measurements/s3-wasabi.md)

## DigitalOcean Spaces

Use `https://REGION.digitaloceanspaces.com` and no compatibility flag.
[Spaces findings](../measurements/s3-digitalocean.md)

## Tigris

`t3://BUCKET[/PREFIX]` is `s3://` at `https://t3.storage.dev`, by default in region `auto`. Amazon's
keys are refused there.

## MinIO

MinIO can end a listing early when more than about a page of keys share a folder name followed
by a byte before `/`, such as `a-1` beside `a/`. A detected omission stops Swath with
`omitted_keys`, identifying the request and an omitted key. [Issue #265](https://github.com/varveio/swath/issues/265).

## TrueNAS

TrueNAS 27's own S3 service needs no compatibility flag: listings, resumes and a dataset
destination were exact on 112,427 keys (27.0.0, measured 2026-12-18). Keep `--all-versions` to eight
workers or fewer. Its versions pages slow with depth, and at 64 workers the run stopped with `stuck`.
ETags there are opaque tokens, not content hashes. [TrueNAS findings](../measurements/s3-truenas.md)

## Apache Ozone

Ozone 2.1.0's S3 gateway needs no compatibility flag: listings and resumes were exact on 116,813 keys. A prefix whose keys mix characters above U+FFFF with U+E000 to U+FFFF stops with
`listing out of order`. Ozone lists no versions. [Ozone findings](../measurements/s3-ozone.md)

## Other stores

Ceph RGW, SeaweedFS and versitygw need no compatibility flag. SeaweedFS and versitygw collapse
`//` to `/`, merging otherwise distinct names. A SeaweedFS source prefix with `//` can stop
with `protocol`. LocalStack can skip or repeat versions for any client. Avoid relying on its
versions listing. [Dated store checks](s3-compatible.md).

## Check a store before you rely on it

Compare an unchanged prefix with an independent client that follows continuation tokens from the
first key. Both may be billed. Compare Swath's total-row `objects`
with the AWS CLI's `Total Objects`.

<!-- compare-count:begin -->
```bash
swath du s3://bkt/logs/ -d 0 --format tsv --endpoint-url "$ENDPOINT" --s3-region "$REGION"
aws s3 ls s3://bkt/logs/ --recursive --summarize --endpoint-url "$ENDPOINT" --region "$REGION" | tail -2
```
<!-- compare-count:end -->

With Bash and the AWS CLI, compare every key, version ID and delete-marker flag. It writes or
replaces two local text files; check their names are free.

<!-- compare-versions:begin -->
```bash
(
  set -eo pipefail
  swath list s3://bkt/logs/ --all-versions --columns key,version_id,is_delete_marker --no-header \
    --endpoint-url "$ENDPOINT" --s3-region "$REGION" | LC_ALL=C sort > swath.tsv
  for kind in Versions:false DeleteMarkers:true; do
    aws s3api list-object-versions --bucket bkt --prefix logs/ --region "$REGION" --endpoint-url "$ENDPOINT" \
      --query "${kind%:*}[].[Key, VersionId]" --output text |
      awk -v k="${kind#*:}" '$0 != "None" { print $0 "\t" k }'
  done | LC_ALL=C sort > aws.tsv
  diff swath.tsv aws.tsv
)
```
<!-- compare-versions:end -->

Use a byte-aware comparison for tabs, newlines, backslashes or controls because Swath escapes
them in TSV. Equal results apply to the prefix checked. Both clients can miss the same keys.
To test the implementation, [run the checker in dedicated scratch buckets](s3check.md).

## Destinations

Use a fresh prefix, separate output credentials, `--output-endpoint-url` and `--output-s3-region`.
B2 lacks the required conditional writes. A recognized B2 destination is refused before listing
(exit 2). Behind a custom hostname the destination check cannot recognize B2. Save locally or
to another store. Source `--s3-compat` does not select a destination.
[Destination permissions and lifecycle rule](s3.md#writing-a-dataset-to-s3).
