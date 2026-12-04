# S3-compatible endpoints

<a id="s3-compatible-stores"></a>

Use `s3://BUCKET[/PREFIX]` with your store's endpoint URL, access keys and signing region.
Swath uses the [AWS credential chain](s3.md#authentication-and-permissions). Set `ENDPOINT` to
the service base (for example, `http://127.0.0.1:9000` for local MinIO) and `REGION` to a region
it accepts. Replace `bkt` with your bucket. This reads metadata under `logs/`, sends listing
requests the store may bill to the bucket owner and saves the names for anyone with access to
the new local `inventory` directory.

<!-- endpoint-prefix:begin -->
```sh
swath list s3://bkt/logs/ --endpoint-url "$ENDPOINT" --s3-region "$REGION" -o inventory
```
<!-- endpoint-prefix:end -->

**Routing.** Without the flag, Swath checks `AWS_ENDPOINT_URL_S3` then `AWS_ENDPOINT_URL`,
unless `AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true`. A shared-config `endpoint_url` in a
profile or its `services` section is ignored. Custom endpoints default to path-style
(`https://host/BUCKET`). Choose `--no-s3-path-style` for virtual-host addressing or
`--s3-path-style` to use paths on AWS. Requests use SigV4 for the selected region.

`HTTPS_PROXY` (or `https_proxy`) applies to HTTPS, including AWS. `HTTP_PROXY` alone
cannot reach an HTTPS service through a required proxy. `NO_PROXY` bypasses specified hosts.
Loopback is always direct. `AWS_CA_BUNDLE` supplies trust when `--ca-bundle` is absent.

For OAuth endpoints such as GCS's XML API, `--s3-bearer-token-command` supplies one line sent
as `Authorization: Bearer TOKEN`, bypassing AWS credentials. It runs under `/bin/sh -c`
(Windows: `cmd.exe /d /s /c`) and refreshes after `--s3-bearer-token-refresh-interval`
(default 45 minutes). Failure, more than 30 seconds, empty output or multiple lines fails the
request with cause `auth`. Pairing the command with `--s3-profile` is refused (exit 2). The published container has no shell. Use the binary or an image
containing the shell and token program.

**Listing mode.** `--s3-compat auto` recognizes R2 and B2 hostnames and otherwise selects
`s3`. Use `r2` or `b2` behind a custom domain or proxy, or `s3` for ordinary S3 behavior.
`--s3-listing auto` chooses folders for R2 and key ranges elsewhere. The source statistics
record `listing` and `listing_reason`. Range listing relies on byte order and continuation
tokens. Detectable omissions stop the run (exit 1, cause `protocol` or `omitted_keys`).
[Diagnose a listing failure](../troubleshooting.md#the-listing-stopped-with-protocol-omitted_keys-or-folder_limit).

## Cloudflare R2

Use `https://ACCOUNT_ID.r2.cloudflarestorage.com` and region `auto`. By default,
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
refuses `--s3-listing range` there. Diagnostic list permits it for experiments and warns
that it can silently miss keys.

Resume keeps saved parts, rereads the path to the last saved key and revisits earlier folders
whose names admit another Unicode spelling (including `Kunden/`, `café/` and Hangul syllables).
In a bucket where most folder names have another spelling, a resume can cost about the requests of a fresh listing.
[R2 run conditions and resume coverage](#r2-folder-walk-and-range-runs).

## Backblaze B2

Use `https://s3.REGION.backblazeb2.com` and its region. Current objects use key ranges.
Swath reorders B2's version and delete-marker entries and clears a spurious latest marker on
continuation. A same-key version and delete marker in the same millisecond cannot be ordered, and
the listing stops with an invalid-page error.
If a versions or folder page ends on a 1,024-byte key, B2 refuses continuation. Current-object
range listings can continue using a shorter bound. On 1,115 entries over eight keys, page sizes
1,000, 7 and 1 at one or eight workers matched the native version listing row for row, including
latest flags and delete markers (measured 2026-11-27 on `us-east-005`).
[B2 qualification and conditions](../internals/providers/s3.md#s3-compatible-stores).

## MinIO

MinIO can end a listing early when more than about a page of keys share a folder name followed
by a byte before `/`, such as `logs-old/…` beside `logs/`. A detected omission stops Swath with
`omitted_keys`, identifying the request and an omitted key. [Issue #265](https://github.com/varveio/swath/issues/265).

## Other stores

Swath handles the tested Tigris text tokens and version markers using the key itself.
Ceph RGW, SeaweedFS and versitygw need no compatibility flag. SeaweedFS and versitygw collapse
`//` to `/`, merging otherwise distinct names. A SeaweedFS source prefix with `//` can stop
with `protocol`. LocalStack can skip or repeat versions for any client. Avoid relying on its
versions listing. [Dated store checks](s3-compatible.md).

## Check a store before you rely on it

Compare an unchanged prefix with an independent client that follows continuation tokens from the
first key. Both clients send potentially billable requests. Compare Swath's total-row `objects`
with the AWS CLI's `Total Objects`.

<!-- compare-count:begin -->
```bash
swath du s3://bkt/logs/ -d 0 --format tsv --endpoint-url "$ENDPOINT" --s3-region "$REGION"
aws s3 ls s3://bkt/logs/ --recursive --summarize --endpoint-url "$ENDPOINT" --region "$REGION" | tail -2
```
<!-- compare-count:end -->

With Bash and the AWS CLI available, compare every key, version ID and delete-marker flag. These commands write or
replace two local text files. Use a directory where those names are free.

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

## To move: docs/measurements/provider-runs.md

### R2 folder walk and range runs

On an R2 test bucket the folder walk matched sorted sequential listings on 21 test shapes
(measured 2026-11-27). At 256 workers it listed 83,435 keys exactly in 3,090 requests.
Folder-walk resume has fake-only coverage. Earlier range runs on 2026-11-27 included
kill/resume and a real R2 destination. [Folder checks](../internals/providers/s3.md#s3-compatible-stores)
and [range runs, commands and limits](../internals/measurements.md#cloudflare-r2-first-run-2026-11-27).
