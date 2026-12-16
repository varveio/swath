# Cloud source adapters

The experimental Go adapters share the [page and lookup contract](pages-and-lookups.md). Choose the adapter for the service that answers your requests. Each source can limit requests in flight (`MaxRequests`, adaptive under throttling) and attempts per second (`RequestRate`, including retries). Zero disables the corresponding cap. Limits apply across calls on that source.

<a id="cloudflare-r2-and-other-s3-compatible-stores"></a>

## S3 and compatible stores

`s3.Open` takes a bucket name and options for region, endpoint, path-style addressing, profile, credentials file or anonymous access. Path-style addressing must be explicit. Otherwise the client uses AWS configuration and credentials as the command does. An unsupported endpoint form or S3 directory bucket returns `listing.ErrUnsupported`. [S3 options](../../source/s3/s3.go) · [Credentials and permissions](../sources/s3.md#authentication-and-permissions)

This example opens a loopback bucket. Paging and walking require `s3:ListBucket`; proving presence needs `s3:GetObject`, and proving absence also needs list permission.

<!-- example: adapter -->
```go
src, err := s3.Open(ctx, "media", s3.Options{
	Endpoint: bucket.URL, Region: "us-east-1", PathStyle: true, Anonymous: true,
})
if err != nil {
	panic(err)
}
defer src.Close()
```

Set `s3.Options.Compat` (or `source.Options.S3Compat`) for the listing behavior. This is the Go equivalent of the CLI’s `--s3-compat`. The zero value and `CompatAuto` recognize R2 and B2 by endpoint hostname under `r2.cloudflarestorage.com` and `backblazeb2.com` respectively, otherwise selecting S3. Select `CompatR2` or `CompatB2` explicitly behind a custom hostname or proxy. An unknown value is `listing.ErrInvalidRequest`.

R2 orders keys by Unicode NFC form and can put a proper prefix after its extensions, such as `a.jpg` after `a.jpg.orig` or `d/` after `d/0`. A level fitting one answer (up to 1,000 entries) can be sorted into byte order and reread when serving subsequent pages. A longer level follows service order until a key violates byte order, then returns `listing.ErrUnsupported`. On R2, Azure and Vercel Blob, sorting each answer separately cannot guarantee byte order across page boundaries. [R2 observations](../measurements/s3-servers.md#cloudflare-r2)

An R2 walk or refresh uses the CLI’s folder-walk algorithm (`--s3-listing tree`). It reads whole folders by continuation, sorts them, and processes child folders in parallel (one at a time with one worker). It never seeks from a start key. The limits are 64 MiB per folder and 256 MiB across active folders. Exceeding either returns `listing.ErrUnsupported`. Reduce workers for aggregate pressure. Retrying the same oversized folder cannot shrink it. A walk with `CompatS3` or `CompatB2` on a recognized R2 host is refused with `listing.ErrUnsupported`: key ranges there can silently miss keys.

## Azure Blob Storage

`azblob.Open` takes an account, container and options. The default Blob endpoint is `https://ACCOUNT.blob.core.windows.net`. Set a replacement Blob endpoint for an emulator, or request anonymous access. Otherwise credential selection is `AZURE_STORAGE_SAS_TOKEN`, then `AZURE_STORAGE_KEY`, then Entra ID. Opening sends no request. [Azure example](../../source/azblob/example_test.go) · [Azure options](../../source/azblob/azblob.go) · [Permissions](../sources/azure.md#authentication-and-permissions)

**Pages.** Flat Azure lists in UTF-16 order, placing supplementary characters before U+E000..U+FFFF. Hierarchical namespaces can put `a/` before `a-b`. A level fitting one answer (up to 5,000 entries) can be sorted and reread. Longer levels are checked in service order. A byte-order violation or a hierarchical directory’s marked blob on such a level gives `listing.ErrUnsupported`.

Azure can return a directory as both a prefix and a blob marked `hdi_isfolder=true`. The page returns one prefix and lookup returns present with its prefix entry. Flat blobs can carry that user metadata too. On encountering one, the adapter checks namespace (Get Account Information, then the Data Lake host as needed) and caches a successful classification. A marked flat blob stays an object. If namespace is indeterminate, the page is unsupported and the lookup unknown. Credential, connection and transient failures keep their classes.

**Lookups.** A missing Get Blob Properties result needs a successful container listing to prove absence. A 403, a missing container (`listing.ErrNotFound`) or a failed probe leaves the key unknown. Grant list permission for pages and absence proofs, and permission to read blob properties for lookups. Observers see List Blobs (including the probe) as list requests, blob properties and namespace calls as metadata requests, the namespace calls unnamed.

**Walks.** Each walk checks namespace, with a diagnostic listing for a directory when the probes are inconclusive and allowed to proceed. Flat walks list each key range in byte order whatever order Azure lists in. Batches from parallel ranges can arrive in any order. Hierarchical walks list directories concurrently; `Workers` 1 reads one directory at a time, not one continuation chain. Use the empty prefix or nonempty name components each ending in `/`; other prefixes return `listing.ErrInvalidRequest`. A directory walk emits its own object row first with trailing slash, size and timestamps. The container has no such row. A missing directory walks empty without error. With `azblob.Options.RefuseHNS` or `source.Options.AzureRefuseHNS` (the CLI’s `--azure-refuse-hns`), a hierarchical or indeterminate namespace is refused before listing with `listing.ErrUnsupported`, retaining the 0.5.0-rc.1 wording “only flat accounts are listed”.

## Google Cloud Storage

`gcs.Open` takes a bucket and options for a JSON API endpoint, credentials file, anonymous access and requester-pays project. Otherwise it uses Application Default Credentials. [GCS example](../../source/gcs/example_test.go) · [GCS options](../../source/gcs/gcs.go) · [Permissions](../sources/gcs.md#authentication-and-permissions)

A page uses one slash-delimited `objects.list`. Continue even after an empty answer with a token. A zero-length folder marker is a real object and appears as `Self` on its own level. Tokens bind the bucket, endpoint and prefix, excluding the billed project. Walks use `startOffset` and `endOffset` ranges. The client decodes a missing object size as zero for both pages and walks.

Pages and walks need `storage.objects.list`. Lookup needs `storage.objects.get`. A 404 with reason `notFound` is ambiguous, so lookup calls `buckets.get` and reports absence only if that succeeds (requires `storage.buckets.get`). A 403 on either operation, a 404 with another reason, a missing bucket or a failed probe leaves the key unknown. Observers see both reads as metadata requests, the bucket probe with an empty name.

<a id="in-the-go-library"></a>

## Vercel Blob

Use `vercel.Open` with the case-sensitive store ID (`store_` followed by letters and digits) or `source.Open` with `vercel://store_ID`. Pass the read-write token in `vercel.Options.Token` or supply `BLOB_READ_WRITE_TOKEN` (required for the generic opener). A malformed ID returns `listing.ErrInvalidRequest`. A missing, malformed or mismatched token returns `listing.ErrAuth` before any request. The adapter reads only listing metadata at the fixed endpoint `https://vercel.com/api/blob`. The token grants read-write access to the store; the adapter only lists. Only the two limits apply from `source.Options`. [Vercel example](../../source/vercel/example_test.go) · [Vercel adapter](../../source/vercel/vercel.go)

Pages request 1,000 entries so every cursor uses its original limit. A folded level fitting one answer can be sorted into byte order and reread. Longer levels continue in service order until a byte-order violation gives `listing.ErrUnsupported`. Lookup lists with the key as prefix until the exact blob appears or all answers are exhausted. Folders and longer names do not prove presence. A rejected token or missing store yields unknown with `ErrAuth` or `ErrNotFound`.

Walks and refreshes use the folder walk with four workers by default and the same 64/256 MiB staging limits as R2. A walk over the limit returns `listing.ErrUnsupported`. Observers see pages, lookups and walks as list requests. Folded page order across cursors, non-slash-ending folded page prefixes and live lookups have only fake coverage. [Private-store CLI qualification and limits](../sources/vercel.md#service-evidence)

## HDFS

Use `hdfs.Open` with the nameservice and every NameNode's HTTP address in `Options.NameNodes`, or `source.Open` with `hdfs://NAMESERVICE` and `source.Options.HDFSNameNodes`. NameNodes of two namespaces are `listing.ErrUnsupported`. Requests carry `user.name` (`Options.User`, else `HADOOP_USER_NAME`). [HDFS example](../../source/hdfs/example_test.go) · [HDFS adapter](../../source/hdfs/hdfs.go)

Keys are paths from the namespace root. A page's prefix is a directory's key (or empty); the page reads that directory whole and sorts it, and past 256 MiB is `listing.ErrUnsupported`. A missing directory is `listing.ErrNotFound`, a file `listing.ErrNotDirectory`. A lookup is one `GETFILESTATUS`; `a/b/` matches a directory only. Walks emit the prefix's entry first. [Refresh one directory](../sources/hdfs.md#refresh)
