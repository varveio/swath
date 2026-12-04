# Write a dataset to a bucket

<a id="writing-to-a-bucket"></a><a id="a-dataset-in-a-bucket"></a>

Publish a listing to a fresh bucket prefix. Keep the work directory on a separate, persistent local disk so you can recover the attempt, including after a VM is replaced.

<a id="what-it-needs"></a>

## Before you begin

Choose a destination under `s3://BUCKET/PREFIX`, `gs://BUCKET/PREFIX` or `az://ACCOUNT/CONTAINER/PREFIX`. Avoid overlap with the source. Swath refuses an existing committed manifest, an overlapping destination, remote overwrite or a missing local `--work-dir` (exit 2). Backblaze B2 is refused as an S3 destination because publication requires conditional creation. [S3 destination requirements](../sources/s3.md#writing-a-dataset-to-s3)

Use a new or empty local work directory for each listing. It holds the lock, recovery records and spill. Parts upload directly as they close. Allow room for spill, a 1 GiB reserve and the records, which grow with part count and key length. On Spot, choose a disk that survives instance deletion. [Size the work disk](../size-a-run.md#other-cases)

Authorize the destination separately. Source anonymous access never grants output access.

| Destination | Output identity and access |
|---|---|
| [S3](../sources/s3.md#writing-a-dataset-to-s3) | Default AWS credential chain or `--output-s3-profile`. Allow bucket listing, put/get/delete of objects and applicable versions, abort multipart upload and list its parts. Configure a lifecycle rule to abort incomplete multipart uploads. |
| [GCS](../sources/gcs.md#writing-a-dataset-to-gcs) | Application Default Credentials or `--output-gcs-credentials-file`. Allow create, get and delete. Incomplete uploads expire. |
| [Azure Blob](../sources/azure.md#writing-a-dataset-to-azure-blob-storage) | Entra ID or explicit `--output-azure-sas-token`. Allow read, write and delete. Incomplete uploads expire. |

## 1. Publish to a fresh prefix

This example reads the `logs/` prefix and writes under `nightly/2026-11-08/` in a separate S3-compatible destination. Set `OUTPUT_ENDPOINT` to its service URL. For Amazon S3 omit the endpoint override and select the destination region. The source billing account pays for LIST requests under its billing policy. The destination account pays for uploads, storage, verification reads and cleanup. Anyone authorized to read the destination can see the published metadata.

<!-- TestDocsBucketPages executes the bounded examples against local fixtures. -->
<!-- publish-prefix:begin -->
```sh
swath list s3://bkt/logs/ -o s3://out/nightly/2026-11-08/ --work-dir work \
  --output-endpoint-url "$OUTPUT_ENDPOINT" --max-duration 6h --no-stats
```
<!-- publish-prefix:end -->

Parts appear before publication. Readers must wait for `manifest.json` and read only the parts it names. Two writers using different work directories cannot both create it. The loser exits 1 (`lost_race`). The winner can create `run.json` and an eligible `cuts.txt` afterward. [Manifest and publication](../format/manifest.md#a-dataset-in-a-bucket)

<a id="interrupted-then-resumed"></a><a id="on-a-preemptible-or-spot-machine"></a>

## 2. Recover using the same work directory

After a preemption, attach the disk to the replacement machine and give its new local path to `swath resume`. The lock is local to the work directory. Neither host identity nor its mount path is part of the run identity. The recorded source, schema, filters, part size, destination region and endpoint still apply. Credentials resolve again.

Restore `--gcs-credentials-file`, `--output-gcs-credentials-file` and `--ca-bundle` at their recorded paths relative to the new working directory or override the relevant credential-file and CA-bundle options. A recorded `--no-verify-ssl` skips its CA bundle. Resupply any required source secret on every resume. An Azure source SAS can come from `AZURE_STORAGE_SAS_TOKEN`. Supply any output Azure SAS again with `--output-azure-sas-token` or the resume is refused. No environment variable substitutes for the destination SAS. A missing prior warns and the resume can proceed without it. Swath disables SDK logging that could expose credentials. With `GOOGLE_SDK_GO_LOGGING_LEVEL=debug` a GCS destination can still log request lines with method, object name and credential-free URL.

Resume downloads each journaled part once to check version, size and SHA-256 before listing again. Budget for those reads. A positive spill cap remains fixed unless overridden. With an absent or zero cap, Swath derives it from the new disk, counting retained spill as available space for that calculation. Intact spill that fits can be reused.

An unresolved manifest creation returns 75, class `unresolved`. Keep every part and resume the same work directory to attempt the identical manifest again. A filesystem or hierarchical-namespace source has no resumable journal. Check whether a manifest exists before deleting anything. If the disk is lost, start at a fresh prefix.

<a id="what-is-left-behind"></a>

## 3. Clean up only confirmed orphans

After commit Swath deletes proven uploads from earlier attempts that the manifest omits. Unconfirmed uploads stay and count in `output.remote.orphans_unproven`. Failed deletes count in `orphans_left` and give the `aftermath_unfinished` warning. The commit stands. Resume the work directory to retry cleanup and the bucket's run report.

An abandoned attempt leaves objects under `PREFIX/data/RUN/`. Its allocation list is in `.swath/remote/allocated` in the work directory. Without the directory you lose that list. Confirm the prefix is abandoned and no commit is unresolved before deleting those objects or expiring that prefix. A new run can start over orphaned parts if there is no manifest, but it does not clean up another run's parts. Never let an expiration rule remove or replace parts under a committed manifest. Aborting incomplete uploads is safe.

<a id="limits"></a>

## Check it worked

<!-- remote-summary:begin -->
```console
$ swath show work | awk 'NR == 1 {print $1, $NF} END {print}'
s3://out/nightly/2026-11-08/ complete
committed from the work directory work (finalized)
```
<!-- remote-summary:end -->

The projection keeps the destination and verdict from the first line, then the final cleanup status. Give `swath show` the work directory. For verification, consult the manifest at the destination and `output.remote` in the report. Saved totals refuse both a bucket URL and its work directory (exit 2). To seed another listing, copy the committed dataset's own cut file to a local path.

A fresh invocation with a different work directory still cannot replace this manifest. The destination check makes a request and refuses the same prefix with exit 2. Swath prints the configured endpoint, shown here on local port 9000. Use a new destination for the next night.

<!-- existing-manifest:begin -->
```console
$ swath list s3://bkt/logs/ -o s3://out/nightly/2026-11-08/ --work-dir next-work --output-endpoint-url "$OUTPUT_ENDPOINT" --no-stats
stderr> swath: s3://out/nightly/2026-11-08/ at http://127.0.0.1:9000: the destination already holds a dataset (manifest.json); replacing a remote dataset is not supported: choose another prefix
```
<!-- existing-manifest:end -->

GCS and Cloudflare R2 have live destination evidence. The R2 record used single-part uploads below the 8 MiB multipart threshold. Amazon S3 and Azure destination procedures are covered by local fakes or emulators. [GCS production runs](../measurements/listing-runs.md#spill-across-production-runs) · [R2 destination run and verifier caveats](../internals/measurements.md#cloudflare-r2-first-run-2026-11-27)

## Next

[Schedule the next generation](../production.md) or [read the remote publication and recovery protocol](../internals/durability.md#a-dataset-in-a-bucket).
