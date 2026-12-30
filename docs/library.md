# Use Swath from Go

<a id="the-go-library"></a>

Use a live source to ask what a directory or object store holds now. Use a saved inventory to answer from the entries Swath already listed.

- <a id="open-by-address"></a>[Open a live source](go/open-a-source.md#open-by-address) by address, or <a id="a-local-directory"></a>[use a directory handle](go/local-directories.md#a-local-directory) your program already holds. Read its <a id="read-the-volume-of-an-opened-directory"></a>[volume ID](go/local-directories.md#read-the-volume-of-an-opened-directory) or an open entry’s <a id="read-the-stored-name-of-an-opened-entry"></a>[stored name](go/local-directories.md#read-the-stored-name-of-an-opened-entry). See <a id="open-page-look-up-close"></a>[how to use and close the source](go/open-a-source.md#open-page-look-up-close) and <a id="require-the-library"></a>[Require the library](go/open-a-source.md#require-the-library) for module setup.
- [Read a saved inventory](../reader/README.md#the-inventory-view) with `reader/view`. It follows the selected snapshot, including slices of older parts after a refresh, and links no cloud SDK.
- <a id="pages"></a>[Page through one level](go/pages-and-lookups.md#pages) or <a id="lookups"></a>[look up an exact key](go/pages-and-lookups.md#lookups). Use the returned <a id="evidence-and-errors"></a>[evidence](go/pages-and-lookups.md#evidence-and-errors) to tell what the source could read.
- <a id="walks"></a>[Walk a whole prefix](go/walk-a-source.md#walks) to consume batches as they arrive. <a id="sum-a-walk-as-du-does"></a>[Summarize the entries](go/summarize-a-walk.md#sum-a-walk-as-du-does) or <a id="draw-the-view-as-swath-du-does"></a>[draw the size view](go/summarize-a-walk.md#draw-the-view-as-swath-du-does).
- <a id="run-the-command-line"></a>[Run the command line](go/run-the-command.md#run-the-command-line) with `command.Main` in a dedicated child process.
- <a id="a-directory-the-program-holds-open"></a>[List a held directory](go/write-a-listing.md#a-directory-the-program-holds-open) or <a id="run-a-listing-from-go"></a>[write a listing from Go](go/write-a-listing.md#run-a-listing-from-go) with `command.List`, or convert a native report with `command.Import` and `report.Validate`. Both stop on context cancellation; `ImportResult.Committed` says whether the output holds a dataset, whatever the error: it stays true for a partial import, whose error matches `command.ErrIncomplete`, and if a post-commit report write fails.
- <a id="refresh-part-of-a-saved-listing"></a>[Refresh a saved prefix](go/refresh-a-prefix.md#refresh-part-of-a-saved-listing) and choose when readers see it. <a id="prune-a-listings-snapshots"></a>[Prune snapshots](go/snapshot-rules.md#prune-a-listings-snapshots) when you can release their parts.

<a id="not-in-the-library-yet"></a>

Every package here is experimental or at version 0: its API may change in any release. `s3.Open` takes no listing mode; `s3.Options.Compat` chooses it, as `--s3-listing auto` does. No package opens HDFS, which only the command lists. Request limits apply within one process, and local walks report no observer requests. See the adapters for <a id="cloudflare-r2-and-other-s3-compatible-stores"></a>[S3-compatible stores](go/object-stores.md#cloudflare-r2-and-other-s3-compatible-stores), <a id="google-cloud-storage"></a>[GCS](go/object-stores.md#google-cloud-storage), <a id="azure-blob-storage"></a>[Azure](go/object-stores.md#azure-blob-storage) and <a id="vercel-blob"></a>[Vercel](go/object-stores.md#vercel-blob).

<details>
<summary>Package paths and entry points</summary>

| Package | What to use |
| --- | --- |
| `github.com/varveio/swath/source` | `Open` by address, then `Page`, `Lookup`, `Walk` and `Close` on the live source. `Protocols`, `Options.CanRefresh`, `ExpandAlias`, `ResolveAlias`, `DecodeOptions` and `DecodeOptionValues` for a program whose users choose the store. |
| `github.com/varveio/swath/source/all` | Import for its side effect to register all address-based providers. |
| `github.com/varveio/swath/source/s3` | `Open` an S3 or S3-compatible bucket. |
| `github.com/varveio/swath/source/gcs` | `Open` a Google Cloud Storage bucket. |
| `github.com/varveio/swath/source/azblob` | `Open` an Azure Blob Storage container. |
| `github.com/varveio/swath/source/vercel` | `Open` a Vercel Blob store. |
| `github.com/varveio/swath/source/hdfs` | Register listing-only HDFS for `Protocols`, option decoding and `command.ListOptions.Connection`. |
| `github.com/varveio/swath/source/local` | `Open` a directory your program holds. |
| `github.com/varveio/swath/refresh` | `Prepare` a snapshot, or make it in two halves on two machines with `ReadPatch` and `ApplyPatch`, read or change its selection with `Current`, `SetCurrent` and `ClearCurrent`, and `Prune` retired snapshots. |
| `github.com/varveio/swath/report` | `Formats`, `Lookup`, and `Validate` for native report formats, tool requirements, and fail-closed `ValidationPolicy` (`AllowLocal` grants filesystem access, `duckdb` selection, and GCS Insights' bearer-token endpoint). |
| `github.com/varveio/swath/command` | `Main` for the command line, `List` for a typed listing, or `Import` for policy-checked native report conversion (`ImportResult.Committed` preserves committed dataset metadata if `--report` fails). |
| `github.com/varveio/swath/reader/listing` | Page, lookup and walk requests, results, entries, evidence and error classes. |
| `github.com/varveio/swath/reader/du` | `New` to tally a walk by prefix. |
| `github.com/varveio/swath/reader/du/tree` | `Select` and `Render` for the terminal view, including custom columns. |

</details>
