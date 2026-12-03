# Vercel Blob

Swath lists the current blobs of one Vercel Blob store. Use
`vercel://store_ID[/prefix]`: the store ID as Vercel shows it in the store's
settings, `store_` followed by letters and digits (`vercel://store_AbC123xyz`),
case-sensitive. The part after the first slash is a literal pathname prefix: `%`, `+`, `?` and `#`
are not decoded or treated as URL parameters.

## Start here

Set `BLOB_READ_WRITE_TOKEN` in your environment to the store's read-write token,
then run:

```sh
swath list vercel://store_ID
swath du vercel://store_ID/uploads/
swath list vercel://store_ID -o ./inventory
```

The token is the store's `BLOB_READ_WRITE_TOKEN`, of the form
`vercel_blob_rw_ID_SECRET`, and its `ID` must be the store ID of the source
without `store_`. A missing, malformed or mismatched token stops the run before
any request (exit 1, cause `auth`). A public delivery URL does not
grant listing access: `--anonymous` is unsupported. Swath only lists; it does not
upload, modify or delete blobs. Vercel's token nevertheless grants read-write
access, so keep it in the environment, outside command arguments and source URLs.
OIDC authentication is not supported in this version.

## How it lists

Vercel's folded API returns direct blobs, virtual folder prefixes and an opaque
continuation cursor. Swath reads each folder to its end, validates its entries,
sorts by the raw UTF-8 bytes of their pathnames and schedules child folders.
Virtual folders create no inventory rows. A real blob named `a/` remains a real
row, emitted when listing that folder.

Vercel always uses the folder walk. It supplies no arbitrary pathname seek, so
the key-range options are refused ([below](#limits-and-known-differences)). Independent folders can run
concurrently. The default is four workers; `--workers` can raise or lower it,
and the adaptive limiter may reduce request concurrency when the service throttles.
A large flat folder remains one cursor chain. Many tiny folders can require far
more listing requests than an expanded sequential listing. Requests may incur
service charges; Swath does not estimate Vercel charges.

The shared request timeout, rate cap and adaptive concurrency controls apply.
For a store that throttles, set `--request-rate` to a suitable rate for its quota.
The service endpoint is fixed; `--endpoint-url` is refused. The native Go client
follows the official Blob SDK's version-13 listing wire format, with Swath's
bounded responses, retries, cancellation and credential redaction.

## Dataset and metadata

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

## Resume

A dataset run keeps a journal of the parts it saved, and `swath resume DIR`
continues an interrupted one ([Stop, resume and refresh](../resume-and-refresh.md)).
No cursor is kept between runs: the resume walks the store from its root again,
reads whole the folders on the path to the last saved key and drops what sorts at
or before it, and skips every folder wholly before that key without a request.
Vercel matches prefixes by their raw bytes, so a folder whose name has another
Unicode spelling is skipped too, unlike on [Cloudflare R2](s3.md#cloudflare-r2).
A store that changed meanwhile is listed as it is now: a blob added before the
key is not in the dataset, one added after it is. A run whose last part was
saved lists nothing again and is committed complete.

## In the Go library

A Go program can open a store with `vercel.Open` (package `github.com/varveio/swath/source/vercel`) or
`source.Open(ctx, "vercel://store_ID", ...)`, with the token in `vercel.Options` or in `BLOB_READ_WRITE_TOKEN`,
and page, look up and walk it, or refresh a prefix of a saved listing
([The Go library](../library.md#vercel-blob)). A walk and a refresh use the folder walk above. A page sorts a
level that one answer of 1,000 entries holds and refuses a longer level that Vercel lists out of byte order; a
lookup is a folded listing with the key as the prefix, since Vercel reads a blob's metadata by its URL, not its
pathname. Neither the page order across cursors, a partial (not `/`-ending) prefix on a folded page, nor a lookup
has been checked against a live store yet: only against a fake of the list API.

## Limits and known differences

- A dataset run keeps a journal, and `swath resume DIR` continues an interrupted
  one after its last saved key ([Resume](#resume)).
- Current blobs only: `--all-versions` is refused (exit 2), and so are
  `--anonymous`, `--endpoint-url`, `--storage-class` and the key-range options
  (`--sequential`, `--max-keys`, `--slow-split`, `--structure=on`, `--seed-from`,
  `--trace`).
- A folder is buffered whole. The defaults allow 64 MiB of staged entries per
  folder and 256 MiB across active folders. Crossing a limit fails with
  `folder_limit`; it never reports a truncated inventory as complete. The limit
  counts retained entries and names, not object content bytes.
- Responses in flight are extra to the staging limits. Each body is capped at
  16 MiB, with additional decoder buffers and strings. The worker count and
  adaptive limiter control simultaneous requests; lower `--workers` to reduce
  response memory. The report shows HTTP activity and `tree.*` staging counters.
- Prefixes without a trailing slash are preserved exactly. The walk begins at
  the containing folder and selects entries by raw prefix; it may read siblings
  outside that prefix, but Vercel's literal prefix matching keeps byte-distinct
  Unicode spellings separate.
- Swath publishes the complete result of the live listing it performed. It is
  not a point-in-time snapshot of a store that changes during the run.

The API supports public and private stores, but the [initial service evidence](../internals/measurements.md#vercel-blob-conformance-2026-11-27) is a private store; public-store behavior and cursor
lifetime across long interruptions have not been established. The folder walk
does not rely on Vercel's native ordering or persist cursors between runs, and a
resume needs none. Resume is tested against fakes; it has not been run against
the service.
