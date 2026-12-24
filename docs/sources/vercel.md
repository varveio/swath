# Vercel Blob

Swath lists the current blobs of one store. Vercel Blob support first shipped in 0.5.0.
Use `vercel://store_ID[/prefix]`. Copy the case-sensitive ID from the store settings,
including `store_` and the letters and digits that follow it.

<a id="start-here"></a>

## The smallest command

Set `BLOB_READ_WRITE_TOKEN` for the store as described under [Authentication and permissions](#authentication-and-permissions).

Replace `store_Test123` and `uploads/` with your store and prefix. Swath reads listing
metadata and leaves the blobs untouched. Vercel may charge the store for requests.
Swath gives no cost estimate.

The command saves sorted Parquet in a new local directory, `inventory`. Anyone with
read access there can read the listed names.

<!-- vercel-prefix:begin -->
```sh
swath list vercel://store_Test123/uploads/ -o inventory
```
<!-- vercel-prefix:end -->

Look for the `complete` verdict. Omit the prefix to list the whole store, or
omit `-o inventory` to print rows.

## Authentication and permissions

Set `BLOB_READ_WRITE_TOKEN` to the store's read-write token in your environment.
In `vercel_blob_rw_ID_SECRET`, the ID must match the store ID without `store_`.
A missing, malformed or mismatched token stops the run before any request (exit 1, cause `auth`).
For several stores, keep each token in its own variable, such as `MEDIA_READ_WRITE_TOKEN`, and name
it with `--vercel-token-env MEDIA_READ_WRITE_TOKEN`. The name must have the form
`PREFIX_READ_WRITE_TOKEN`, in uppercase.

Keep the token out of arguments and URLs. A public delivery URL
grants no listing access. The CLI supports neither anonymous access nor OIDC for Vercel Blob.

<a id="how-it-lists"></a>

## Options for this source

The version-13 folded listing API returns blobs, child folder prefixes and a cursor.
Swath reads each folder to the end, validates its entries and sorts pathnames by raw UTF-8
bytes. Virtual folders create no rows. A real blob named `a/` appears when Swath lists
that folder.

The prefix after the store ID is literal, including `%`, `+`, `?` and `#`. Without a
trailing slash, Swath starts in the containing folder and may read siblings while
selecting matching pathnames. Byte-distinct Unicode spellings stay separate.

Start with the Vercel default of four workers. Independent folders can run concurrently,
but a large flat folder has one cursor chain. Many tiny folders can require far more
requests than an expanded sequential listing. The adaptive limiter can reduce concurrency
under throttling. Use `--request-rate` to cap requests for your quota. The shared request timeout applies.

## Writing a dataset

Supported object-store destinations use their own
credentials and require a local work directory. Vercel Blob is source-only. [Dataset destinations](README.md)

## Limits and known differences

- The folded API has a fixed endpoint and no arbitrary pathname seek. Swath refuses
  `--endpoint-url` and `--seed-from`; under `swath diag list` it also refuses `--sequential`,
  `--max-keys`, `--slow-split`, `--structure`, `--no-seed`, `--trace`,
  `--seed-from-tile-pages` and `--seed-from-window-rows`.
- Swath refuses `--all-versions` (exit 2) and `--storage-class`. You can filter by pathname,
  size or modification time. See the [row schema](../format/schemas.md#schema-registry).
- Swath buffers up to 64 MiB of entries and names per folder and 256 MiB across active
  folders. Exceeding either limit stops the run with `folder_limit`; it never reports a truncated
  inventory as complete. Each in-flight
  response adds up to 16 MiB of body plus decoder buffers and strings. Lower `--workers`
  to reduce concurrent responses. The report records HTTP activity and `tree.*` counters. See [folder-limit failures](../guide/troubleshoot-a-run.md#the-listing-stopped-with-protocol-omitted_keys-or-folder_limit).

## Resume

An interrupted dataset run keeps its published parts. Resume starts at the listing root,
skips folders wholly before the last saved key and rereads folders on the path to it.
It skips an earlier folder even if its name has another Unicode spelling, unlike on
[Cloudflare R2](s3-endpoints.md#cloudflare-r2). It needs no saved cursor.

Swath drops keys at or before the last saved key, including newly added blobs in that range.
A changing store is observed over the listing interval. [What a listing covers](../results.md#observation-time)

If the walk already reached the end and saved its last part, resume commits without
listing again. See [Resume an interrupted run](../resume-and-refresh.md#resume-an-interrupted-run).

## Service evidence

On 2026-11-27 the compiled CLI listed 29 edge-case objects, 411 bytes, at one and
eight workers in a private store in iad1. The eight-worker run peaked at four simultaneous
requests under a reservation since removed; live concurrency above four is unmeasured.
Public stores, concurrent service-side writes, long-lived cursors, live folders with over
1,000 child prefixes, and process-kill recovery remain unqualified.

On that build a rate-limited deadline stopped after one request with exit 124 and no manifest;
resume was refused with exit 2. Successful resume, lookup and
folded page order across cursors have only been tested against fakes. The live checks did
not establish how overwrites affect the reported time, or memory usage or speed on large flat stores.
[Private-store run and its limits](../internals/measurements.md#vercel-blob-conformance-2026-11-27)

- <a id="dataset-and-metadata"></a>[Read the metadata for a Vercel listing](../format/swath-metadata.md#dataset-and-metadata).

- <a id="in-the-go-library"></a>[Page, look up or walk a store from Go](../go/object-stores.md#in-the-go-library).
