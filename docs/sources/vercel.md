# Vercel Blob

Swath lists the current blobs of one store. Vercel Blob is new in the 0.5.0 pre-releases
(0.5.0-rc.3 is the latest). Swath 0.4.0, the latest stable release, does not include it.
Use `vercel://store_ID[/prefix]`. Copy the case-sensitive ID from the store settings,
including `store_` and the letters and digits that follow it.

## Start here

Set `BLOB_READ_WRITE_TOKEN` to the store's read-write token in your environment.
In `vercel_blob_rw_ID_SECRET`, the ID must match the store ID without `store_`.
A missing, malformed or mismatched token stops the run before any request (exit 1, cause `auth`).

Keep the token out of arguments and URLs. A public delivery URL
grants no listing access. The CLI supports neither anonymous access nor OIDC for Vercel Blob.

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
omit `-o inventory` to print rows. Supported object-store destinations use their own
credentials and require a local work directory. Vercel Blob is source-only. [Dataset destinations](README.md)

## How it lists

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

## Limits and known differences

- The folded API has a fixed endpoint and no arbitrary pathname seek. Swath refuses
  `--endpoint-url` and `--seed-from`; under `swath diag list` it also refuses `--sequential`,
  `--max-keys`, `--slow-split`, `--structure`, `--no-seed`, `--trace`,
  `--seed-from-tile-pages` and `--seed-from-window-rows`.
- Swath refuses `--all-versions` (exit 2) and `--storage-class`. You can filter by pathname,
  size or modification time. See the [row schema](../dataset.md#schema-registry).
- Swath buffers up to 64 MiB of entries and names per folder and 256 MiB across active
  folders. Exceeding either limit stops the run with `folder_limit`; it never reports a truncated
  inventory as complete. Each in-flight
  response adds up to 16 MiB of body plus decoder buffers and strings. Lower `--workers`
  to reduce concurrent responses. The report records HTTP activity and `tree.*` counters. See [folder-limit failures](../troubleshooting.md#the-listing-stopped-with-protocol-omitted_keys-or-folder_limit).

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

## To move: docs/format/swath-metadata.md

### Dataset and metadata

The schema is [`swath/vercel-objects/v1`](../dataset.md#schema-registry): `key`,
`size`, `last_modified` and `etag`. `last_modified` preserves the list API's
`uploadedAt` value, normalized to UTC microseconds. This mapping follows Vercel's
[SDK `get()` implementation](https://github.com/vercel/storage/blob/bf0c1c5446618fe86d67a9297cd21a58eb9a7274/packages/blob/src/get.ts#L242-L264),
which exposes the HTTP `Last-Modified` header as `uploadedAt`. Swath keeps the list
value's finer precision rather than substituting the HTTP header's whole seconds.
This does not establish
a separate creation time, nor a guarantee that metadata-only operations advance
this value. Overwrite behavior has not been independently qualified live.

Size, pathname and modification-time filters work on the reported values;
`--storage-class` is refused because Vercel supplies no storage class. The ETag
is opaque. URLs and synthetic folder rows are omitted.

Datasets can be written to a local directory or an existing supported object-store
destination. Vercel Blob itself is not an output destination. `du` works both on
the live source and on a saved dataset; its newest time uses `last_modified`.
Storage class remains unavailable in the saved inventory view.

## To move: docs/go/object-stores.md

### In the Go library

A Go program can open a store with `vercel.Open` (package `github.com/varveio/swath/source/vercel`) or
`source.Open(ctx, "vercel://store_ID", ...)`, with the token in `vercel.Options` or in `BLOB_READ_WRITE_TOKEN`,
and page, look up and walk it, or refresh a prefix of a saved listing
([The Go library](../library.md#vercel-blob)). A walk and a refresh use the folder walk above. A page sorts a
level that one answer of 1,000 entries holds and refuses a longer level that Vercel lists out of byte order; a
lookup is a folded listing with the key as the prefix, since Vercel reads a blob's metadata by its URL, not its
pathname. Neither the page order across cursors, a partial (not `/`-ending) prefix on a folded page, nor a lookup
has been checked against a live store yet: only against a fake of the list API.
