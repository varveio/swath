# Check an S3 implementation's listing

<a id="why-listing-answers-matter"></a>

Use two disposable buckets to find out whether a client can trust the keys, order and continuation tokens your endpoint returns. A wrong token can silently drop objects. On 2026-11-29 a Tigris listing returned just 1,200 of 2,000 keys when the 1,000th key contained an escape character. [Tigris findings](../measurements/s3-servers.md#tigris)

<a id="get-the-binary"></a>
<a id="run-it-in-five-minutes"></a>

## Before you begin

The checker first shipped in the 0.5.0-rc.2 tools archive. Choose `swath-tools-VERSION-OS-ARCH.tar.gz` on Linux or macOS, or `swath-tools-VERSION-windows-ARCH.zip` on Windows. Stable 0.4.0 predates the checker. Extract the verified tarball on Linux or macOS, or the ZIP containing `swath-s3check.exe` on Windows. It also carries `swath-replay`, `LICENSE`, `NOTICE` and third-party notices. There is no checker image. For a source install, select the `cmd/swath-s3check` package at the desired module tag. [Install a release](../install.md#install-a-release) · [Verify the download](../install.md#verify-the-download)

<a id="make-two-scratch-buckets"></a>

## 1. Prepare the buckets and credentials

Create a scratch bucket (here `bkt`) and a different scratch bucket with versioning enabled (`vbkt`). With the AWS CLI, select the scratch service with `--endpoint-url` and use the `s3api create-bucket` operation for each and `put-bucket-versioning` with `Status=Enabled` for the second. Outside AWS `us-east-1`, supply the region's `LocationConstraint` when creating a bucket. Omitting the second bucket skips the three versions checks.

<a id="permissions"></a>

Give the checker these permissions on both buckets. Scope object permissions to the run's prefix, by default `swath-s3check/*` in each bucket. Bucket-level actions need the bucket ARN itself.

| Request | Permission |
|---|---|
| `ListObjectsV2` | `s3:ListBucket` |
| `ListObjectVersions` | `s3:ListBucketVersions` |
| `GetBucketVersioning` | `s3:GetBucketVersioning` |
| `PutObject`, plain and with `If-None-Match` or `If-Match` | `s3:PutObject` |
| `GetObject`, `HeadObject` | `s3:GetObject` |
| `HeadObject` with `versionId` | `s3:GetObjectVersion` |
| `DeleteObject` | `s3:DeleteObject` |
| `DeleteObject` with `versionId` | `s3:DeleteObjectVersion` |

Even the first bucket needs `ListObjectVersions` for the preflight unless the unversioned store answers 501 (not implemented).

<a id="credentials-region-and-tls"></a>

Set `ENDPOINT` to your scratch service's URL. The checker signs with SigV4 using the AWS SDK's default credentials chain, including `AWS_ACCESS_KEY_ID`, `AWS_SECRET_ACCESS_KEY`, optional `AWS_SESSION_TOKEN`, or the shared config and credentials profile selected by `AWS_PROFILE`. The signing region comes from `--region`, then `AWS_REGION`, `AWS_DEFAULT_REGION` or `us-east-1`. Use `--virtual-host` for a bucket in the hostname. Use `--ca-bundle FILE` (default `AWS_CA_BUNDLE`) to trust a private PEM CA alongside system roots. `--no-verify-ssl` disables certificate verification with a warning. `--anonymous` sends unsigned requests.

<a id="run"></a>
<a id="what-it-does-to-the-buckets"></a>

## 2. Run the checks

Use empty buckets without Object Lock, replication or event notifications. The scratch buckets’ account can incur charges for requests and retained data. Replication can copy the fixtures, notifications can disclose the writes, and retention can prevent deletion. Keep the journal on persistent disk until cleanup succeeds. If the process dies, use the journal with the cleanup command before retiring the runner. Ctrl-C starts cleanup. A second Ctrl-C ends the process and leaves the journal for recovery.

The checker chooses a fresh prefix under `--prefix` (default `swath-s3check/`) using UTC time and 64 random bits. It requires an empty prefix, checks versioning and writes a probe object to each bucket. The preflight requires versioning enabled on the second bucket. Each check then plants small objects under its own folder, including keys up to 1,025 bytes, control characters and dot segments. It tests conditional writes, versions and delete markers. Every write is journaled before sending and its outcome recorded afterward. Run from the directory holding the binary:

<!-- sample:run-command:begin -->
```sh
./swath-s3check run --endpoint "$ENDPOINT" --region us-east-1 \
  --bucket bkt --versions-bucket vbkt --target "Example Store 4.2"
```
<!-- sample:run-command:end -->

This example uses the default selection. The target label is for the receipt and report. The checker prints the following to stdout when run against a local fake with one known deviation. Endpoint, build and run stamp are illustrative. Before the first write, check the buckets, prefix, estimated requests and journal path:

<!-- sample:run-start:begin -->
```text
swath-s3check 0.5.0: checking Example Store 4.2
  endpoint  https://s3.example.com, region us-east-1
  buckets   bkt, versioned: vbkt
  prefix    swath-s3check/20261130T094512Z-3f9c0a1b2c3d4e5f/
  writes    about 233 objects, then deletes them (about 699 requests with the cleanup's, besides the listings)
  journal   swath-s3check-20261130T094512Z-3f9c0a1b2c3d4e5f.journal: keep it until the cleanup succeeds
  receipt   swath-s3check-20261130T094512Z-3f9c0a1b2c3d4e5f.json
Use a scratch bucket without Object Lock, replication or event notifications: the run writes objects there and deletes them.
```
<!-- sample:run-start:end -->

Read each check's verdict and first finding. The excerpt omits intervening check lines. The receipt records all the exchanges.

<!-- sample:run-progress:begin -->
```text
planting fixtures and judging 24 checks
[ 1/24] key-charset              conforms
[ 2/24] order-prefix-key         conforms
[ 3/24] order-unnormalized       conforms
[ 4/24] prefix-raw-bytes         conforms
…
[ 9/24] start-after-in-folder    deviates  silent start-after "a/" at max-keys 5: 3 missing ("a/1", "a/2", "a/3") (+1 more)
…
[24/24] conditional-put          conforms
cleaning up: deleting what the journal records
cleaned up: nothing left
24 checks: conforms 23, deviates 1; the checks sent 450 requests (233 PUTs); the preflight 7, the cleanup 472
conforms: the store answered as S3 does
deviates: breaks a rule AWS documents, at a severity:
  silent: a client that follows S3's rules gets wrong output and cannot tell
-v shows each check's rule and every finding; the receipt keeps every request and answer.
receipt: swath-s3check-20261130T094512Z-3f9c0a1b2c3d4e5f.json
its report: ./swath-s3check report swath-s3check-20261130T094512Z-3f9c0a1b2c3d4e5f.json
```
<!-- sample:run-progress:end -->

Add `--costly` to include fixtures of 1,001 and 500 objects (about 1,500 more PUTs). The AWS control sent 1,954 check requests including 1,734 PUTs, seven preflight requests and 3,474 cleanup requests. [Control run](../measurements/s3-servers.md#aws-s3)

<a id="dispute-a-finding"></a>

## 3. Inspect the receipt

Use the printed report command to read the local receipt offline. Check the selection, findings and cleanup state. Review the receipt for identifying information before sharing it. For a disputed finding, select the check by ID with `--only` and use `--keep` to leave its fixture in the bucket. Send the report's signed curl request under the **new** prefix, then run the printed cleanup command. To check the rule, repeat on two AWS scratch buckets under the same precautions. If AWS answers the same way, supply both reviewed receipts. If the documented rule is wrong, supply the AWS page.

## Check it worked

Look for `cleaned up: nothing left` and the receipt path. Cleanup deletes recorded objects and versions by ID where available, verifies deletion (normally HEAD 404) and lists the run's prefix in each bucket. It leaves unknown keys alone. For transient cleanup failures the checker makes up to five attempts, with 3.75 s of backoff in addition to request time. A clean run removes its journal. [Cleanup verification and the folder-marker exception](../internals/providers/s3.md)

If cleanup cannot establish that everything is gone, the run exits 2 even if the checks conform. Here the fake refused one delete:

<!-- sample:cleanup-left:begin -->
```text
cleaning up: deleting what the journal records
cleaned up, but 1 left
1 check: conforms 1; the checks sent 10 requests (4 PUTs); the preflight 7, the cleanup 14
left: bucket "swath-s3check/20261130T094512Z-3f9c0a1b2c3d4e5f/start-after-exclusive/b": 403 AccessDenied
finish the cleanup with: ./swath-s3check cleanup --endpoint https://s3.example.com --region us-east-1 --bucket bkt --versions-bucket vbkt swath-s3check-20261130T094512Z-3f9c0a1b2c3d4e5f.journal
receipt: swath-s3check-20261130T094512Z-3f9c0a1b2c3d4e5f.json
its report: ./swath-s3check report swath-s3check-20261130T094512Z-3f9c0a1b2c3d4e5f.json
```
<!-- sample:cleanup-left:end -->

Restore delete permissions and run the **printed** cleanup command with the same endpoint, buckets and journal. Confirm the cleanup succeeds before discarding the journal. By default it is named `swath-s3check-STAMP-RANDOM.journal` in the working directory. Use `--journal FILE` to choose another location.

## Next

- <a id="read-the-output"></a>[Read the output](../reference/s3check.md#read-the-output) and <a id="verdicts-and-severities"></a>[interpret verdicts and severities](../reference/s3check.md#verdicts-and-severities).
- <a id="exit-status"></a>[Look up an exit status](../reference/s3check.md#exit-status) or <a id="the-receipt-and-the-report"></a>[inspect the receipt and report](../reference/s3check.md#the-receipt-and-the-report).
- <a id="the-checks"></a>[Find a check](../reference/s3check.md#the-checks) or <a id="run-it-in-ci"></a>[run the checker in CI](../guide/automate-s3check.md#run-it-in-ci).
- <a id="what-a-pass-means"></a>[Interpret a pass](s3-compatible.md#how-these-results-are-produced) or <a id="send-results-or-a-correction"></a>[send results or a correction](s3-compatible.md#corrections-and-retests).
