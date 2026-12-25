# Google Cloud Storage

Use `gs://BUCKET[/PREFIX]` for current objects. Swath reads the JSON API. Choose the [string prefix](README.md#string-prefixes) for the objects you need.

## The smallest command

This lists one public Landsat prefix without a Google account. The bucket owner may incur listing
charges. Swath reads object metadata and saves sorted Parquet in a new local directory.
Anyone who can read `inventory` can read the listed names.

<!-- gcs-prefix:begin -->
```sh
swath list gs://gcp-public-data-landsat/LC08/01/001/ --anonymous -o inventory
```
<!-- gcs-prefix:end -->

Check the closing coverage verdict. Omit the destination to print rows. For totals alone, list the prefix one level down.

<!-- gcs-totals:begin -->
```sh
swath du gs://gcp-public-data-landsat/LC08/01/001/ -d 1 --anonymous
```
<!-- gcs-totals:end -->

## Authentication and permissions

For private data, omit `--anonymous`. Grant `storage.objects.list` on the bucket, including for
`--all-versions`. Swath requests the read-only storage scope. Choose a service-account or
authorized-user JSON file with `--gcs-credentials-file FILE`, or use Application Default
Credentials (ADC). ADC tries `GOOGLE_APPLICATION_CREDENTIALS`, the local gcloud ADC file and
the Google Cloud metadata server. Missing ADC or a file that cannot be loaded stops the listing
with exit 1, cause `auth`. [Object-store connections](../reference/store-connections.md).

## Options for this source

For a requester-pays bucket, `--gcs-billing-project PROJECT` bills requests to that project
and becomes part of the run's identity. `--all-versions` includes live and noncurrent
generations. [List every version](../all-versions.md).

For a service such as fake-gcs-server, `--endpoint-url` replaces the JSON API base,
`https://storage.googleapis.com/storage/v1/`. Prefer the native source for GCS. Its XML API
also works through an S3 source with endpoint `https://storage.googleapis.com` and
`--s3-bearer-token-command 'gcloud auth print-access-token'`.

For this S3-compatible route, `--s3-bearer-token-command` supplies one line sent
as `Authorization: Bearer TOKEN`, bypassing AWS credentials. It runs under `/bin/sh -c`
(Windows: `cmd.exe /d /s /c`) and refreshes after `--s3-bearer-token-refresh-interval`
(default 45 minutes). Failure, more than 30 seconds, empty output or multiple lines fails the
request with cause `auth`. The error gives the command's exit status but not what it wrote to stderr,
which may hold the token: run it yourself to see why it failed. Pairing the command with
`--s3-profile` is refused (exit 2). The published container has no shell. Use the binary or an image
containing the shell and token program.

## Writing a dataset to GCS

Use `-o gs://BUCKET/PREFIX --work-dir DIR` to publish to a fresh prefix. Destination credentials
use the read-write scope. Choose `--output-gcs-credentials-file FILE` (a service-account key or
authorized-user JSON) or ADC. The source's file and anonymous mode do not carry over. The
destination credentials resolve again on resume. Give the new file path if you rotated the key.

Grant `storage.objects.create`, `storage.objects.get` and `storage.objects.delete` on the
destination prefix. Swath deletes its proven orphans by generation. An explicit
`--output-endpoint-url` uses the SDK's base URL form. Without one, `STORAGE_EMULATOR_HOST`
in the environment selects that emulator, and Swath sends it no credentials, even with
`--output-gcs-credentials-file`. Either choice stays fixed for the run. Unfinished
resumable upload sessions expire on their own, so no lifecycle rule is needed.
[Bucket publication and cleanup](../guide/write-to-a-bucket.md#writing-to-a-bucket).

## Limits and known differences

Soft-deleted objects are absent even with `--all-versions`. Swath estimates request cost at
the GCS reference rate only with the default service endpoint. The private in-region run on 2026-11-06 listed a 5.1-million-object bucket.
It used the merged port before the engine changes. Public buckets have also been listed. The versions qualification covers one small public
bucket. The 35 public S3 listings recorded on 2026-11-13 wrote their datasets to GCS using
default credentials. [GCS run conditions](../internals/measurements.md#gcs-route-parity), [production runs](../internals/measurements.md#spill-at-billion-scale-and-a-spill-cap-too-small-2026-11-13)
and [provider qualifications](../measurements/provider-runs.md#what-has-run-against-the-real-service).
