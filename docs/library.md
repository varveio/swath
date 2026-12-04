# Use Swath from Go

<a id="the-go-library"></a>

Use a live source to ask what a directory or object store holds now. Use a saved inventory to answer from the entries Swath already listed.

- [Open a live source](#open-by-address) by address, or [use a directory handle](#a-local-directory) your program already holds. See [Require the library](#require-the-library) for module setup.
- [Read a saved inventory](../reader/README.md#the-inventory-view) with `reader/view`. It follows the selected snapshot, including slices of older parts after a refresh, and links no cloud SDK.
- [Page through one level](#pages) or [look up an exact key](#lookups). Use the returned [evidence](#evidence-and-errors) to tell what the source could read.
- [Walk a whole prefix](#walks) to consume batches as they arrive. [Summarize the entries](#sum-a-walk-as-du-does) or [draw the size view](#draw-the-view-as-swath-du-does).
- [Run the command line](#run-the-command-line) with `command.Main` in a dedicated child process.
- [Write a listing from Go](#run-a-listing-from-go) with `command.List` when your program owns cancellation and needs typed options.
- [Refresh a saved prefix](#refresh-part-of-a-saved-listing) and choose when readers see it. [Prune snapshots](#prune-a-listings-snapshots) when you can release their parts.

<a id="not-in-the-library-yet"></a>

Every package here is experimental or at version 0: its API may change in any release. `s3.Open` takes no listing mode; `s3.Options.Compat` chooses it, as `--s3-listing auto` does. Request limits apply within one process, and local walks report no observer requests. See [Cloud source adapters](#cloudflare-r2-and-other-s3-compatible-stores).

<details>
<summary>Go API details and examples</summary>

## To move: docs/go/open-a-source.md

Swath's listing code is also a Go library: a program can open an S3 or GCS bucket, an Azure container, a Vercel
Blob store or a local directory and ask it, during its own run, for the next children of a prefix (a **page**), for what is at exactly
one key (a **lookup**) or for everything under a prefix (a **walk**), with no `swath` process and no output files. A
`Source` links neither Swath's command, its flags nor its Parquet writer. A program can also run
the whole command line ([Run the command line](#run-the-command-line)).

The library is **experimental**: it is implemented and tested, but its API may change in any release.

| Package | What it holds |
|---|---|
| `github.com/varveio/swath/source` | `Open`, which opens a `Source` from an address through the providers the program links; `Source`, an opened live location, and its `Page`, `Lookup`, `Walk` and `Close` |
| `github.com/varveio/swath/source/all` | nothing but imports: it links every provider `source.Open` takes an address of |
| `github.com/varveio/swath/source/s3` | `Open`, which opens a bucket of Amazon S3 or of an S3-compatible store as a `Source` |
| `github.com/varveio/swath/source/gcs` | `Open`, which opens a Google Cloud Storage bucket as a `Source` ([Google Cloud Storage](#google-cloud-storage)) |
| `github.com/varveio/swath/source/azblob` | `Open`, which opens an Azure Blob Storage container as a `Source` ([Azure Blob Storage](#azure-blob-storage)) |
| `github.com/varveio/swath/source/vercel` | `Open`, which opens a Vercel Blob store as a `Source` ([Vercel Blob](#vercel-blob)) |
| `github.com/varveio/swath/source/local` | `Open`, which opens a directory the program opened as a `Source` ([A local directory](#a-local-directory)) |
| `github.com/varveio/swath/refresh` | `Prepare`, which lists one directory of a saved local listing, or one key prefix of a saved bucket listing, again and writes a new snapshot of the listing with those rows replaced ([Refresh part of a saved listing](#refresh-part-of-a-saved-listing)); `Current`, `SetCurrent` and `ClearCurrent`, which read, atomically update and remove the dataset's `CURRENT` snapshot pointer; `Prune`, which removes the snapshots and parts a program no longer keeps ([Prune a listing's snapshots](#prune-a-listings-snapshots)) |
| `github.com/varveio/swath/command` | `Main`, the whole `swath` command line as a function ([Run the command line](#run-the-command-line)); `List`, one `swath list` run from typed options ([Run a listing from Go](#run-a-listing-from-go)), of a directory the program holds open too ([A directory the program holds open](#a-directory-the-program-holds-open)) |
| `github.com/varveio/swath/reader/listing` | the requests, results, entries, evidence and error classes ([the listing contract](../reader/README.md#the-listing-contract)) |
| `github.com/varveio/swath/reader/du` | `New`, a `Tally` that sums a walk's entries per key prefix by du's rules ([Sum a walk as du does](#sum-a-walk-as-du-does)) |
| `github.com/varveio/swath/reader/du/tree` | `Select` and `Render`, which choose and draw the view `swath du` shows on a terminal, with columns of the program's own ([Draw the view as `swath du` does](#draw-the-view-as-swath-du-does)) |

Pages, lookups and walks answer from the location as it is during the call. To ask the same questions of a saved inventory
instead, or for the totals under several prefixes (a summary), open it with the `reader/view` package
([the inventory view](../reader/README.md#the-inventory-view)).

### Require the library

```bash
go get github.com/varveio/swath@vX.Y.Z
```

The repository is one Go module: `reader`, `objfile`, `source` and `command` are packages of
`github.com/varveio/swath`, and a program builds only the ones it imports. In 0.4.0 and 0.5.0-rc.1 `reader` and
`objfile` were modules with versions of their own. A program that required them moves by requiring the module
and dropping the old requirements, or Go reports an ambiguous import:

```bash
go get github.com/varveio/swath@vX.Y.Z github.com/varveio/swath/reader@none github.com/varveio/swath/objfile@none
```

### Open by address

```go
import (
	"github.com/varveio/swath/source"
	_ "github.com/varveio/swath/source/s3" // links s3:// addresses
)

src, err := source.Open(ctx, "s3://example-bucket", source.Options{Region: "eu-west-1"})
```

`source.Open` takes `s3://BUCKET`, `gs://BUCKET`, `az://ACCOUNT/CONTAINER` or `vercel://store_ID`, as the command
does. An address names a bucket, container or store only: a key prefix goes in each page, lookup or walk request, and an address with one is
`listing.ErrInvalidRequest`. User information in the address authority also returns `listing.ErrInvalidRequest`.
`Open` opens the providers the program links, as `database/sql` opens its drivers:
import one provider's package for its side effect, several, or `github.com/varveio/swath/source/all` for every
one; a program links only the cloud SDKs of the providers it imports. An address whose provider is not linked is
`listing.ErrUnsupported`, and its message names the import to add. `source.Options` holds every provider's
settings, each field naming the providers that read it; the others ignore it.

A program that names its provider in code can call that package's own `Open` and `Options` instead, as below, and
the compiler checks them. A local directory has no address: `local.Open` takes the directory the program opened.

`source.RequestURL` uses the same address, provider imports and endpoint settings to resolve the request's host,
scheme and port before opening a source, without sending a request. For Azure it resolves the Blob service endpoint.

Call `Source.Describe` on an opened source for its request destination and any placement facts the provider
supplies. `Location`, `LocationKind` and the members of `ExtraLocations` use the provider's spelling in lowercase.
Fields stay empty when the provider cannot supply them. Each placement read makes at most one attempt.

- GCS reads `buckets.get` with `storage.buckets.get` permission. It can return the location, placement kind and
  members of a custom dual-region placement.
- S3 reads the `x-amz-bucket-region` header from [HeadBucket](https://docs.aws.amazon.com/AmazonS3/latest/API/API_HeadBucket.html).
  Swath can use the header from a temporary or permanent redirect without following it.
  For general purpose buckets, this uses the same `s3:ListBucket` permission as listing. The placement kind and
  extra locations are empty.
- Azure Blob returns its Blob service destination. The data-plane requests Swath uses give no location.
- Vercel Blob returns its fixed list endpoint, `https://vercel.com/api/blob`, and no location; `Endpoint` does not
  change it.
- A local directory has an empty description.

Errors match `listing.ErrNotFound`, `listing.ErrAuth` or `listing.ErrUnavailable` with `errors.Is`.
GCS and S3 placement failures report the error class and numeric HTTP status when available, including in
request observer results. Cancellation returns the context's error.
`source.PlacementFailureDetails` returns a placement failure's numeric `Status` (0 without an answer), its `Class`
and whether it is `Transient`, through any wrapping, and false for any other error, cancellation included.

### Open, page, look up, close

```go
ctx := context.Background()
src, err := s3.Open(ctx, "example-bucket", s3.Options{Region: "eu-west-1"})
if err != nil {
	log.Fatal(err)
}
defer src.Close()

req := listing.PageRequest{Prefix: []byte("logs/"), Limit: 100}
for {
	page, err := src.Page(ctx, req)
	if err != nil {
		log.Fatal(err)
	}
	if page.Self != nil {
		fmt.Printf("an object at exactly %s\n", page.Self.Key)
	}
	for _, e := range page.Entries {
		fmt.Println(e.Kind, string(e.Key))
	}
	if page.Next == "" {
		break
	}
	req.Token = page.Next
}

r, err := src.Lookup(ctx, []byte("logs/2026-11-17.gz"))
if err != nil {
	log.Fatal(err)
}
switch {
case r.State == listing.LookupPresent:
	fmt.Println("present, read at", r.Evidence.Finished)
case r.State == listing.LookupAbsent:
	fmt.Println("absent")
case errors.Is(r.Reason, listing.ErrAuth):
	fmt.Println("unknown: not authorized to tell")
default:
	fmt.Println("unknown:", r.Reason)
}
```

The same program is the package's [`Example`](../source/s3/example_test.go), which the tests compile.

`Open` builds the bucket's client and may load credentials; it lists nothing, so a bucket that is not there fails
the first call. `s3.Options` takes the region, an S3-compatible endpoint and path-style addressing, a profile, a
credentials file, unsigned access to a public bucket, two limits on the requests the source sends: how many at
once (an adaptive limit that backs off while the service throttles) and how many per second, and the S3-compatible
store the bucket is on ([Cloudflare R2](#cloudflare-r2-and-other-s3-compatible-stores)). Credentials otherwise
come from the environment, as for the command ([Authentication and permissions](sources/s3.md#authentication-and-permissions)).
A `Source` is safe for concurrent use and keeps its client and limits for as long as the program keeps it.

## To move: docs/go/pages-and-lookups.md

### Pages

A page is one delimiter listing of one level, by `/` only: one request, the client's retries included, and no
request per child. Its entries come in byte order, so a prefix `a/` sorts after an object `a.txt`, and every page
continues after the last key of the one before. A child prefix is an entry of kind `prefix`; it says nothing about an
object whose key is exactly that prefix. Such an object comes back once, as the `Self` of the page that reads it,
never as a child. A prefix is taken literally: `a` holds `a.txt`, `a0` and the prefix `a/`, so ask for `a/` to list
the folder `a`. A prefix exists only through the keys that begin with it: one with none pages empty, never
`listing.ErrNotFound`. `Limit` bounds the children; `Self` comes beside them, though the page that holds it may hold
one child fewer, since the store's own page size counts it. A page asks the store for at least two children, since at
one some S3-compatible stores end a level early (Tigris answers a folder with its marker alone, marked final). When the
store answers more children than `Limit`, which it can only at `Limit` 1, the page returns the first `Limit`, and its
token reads that answer again, leaving out what the page returned: each page is one request.

A page may be short, or empty, and still carry a token: only an empty `Next` ends the level. The token is opaque and
bound to the bucket, the endpoint and region it is read through, and the prefix; given with another, it is refused
before any request. Every page is checked before it is returned: a key outside the prefix, below one of its
children or out of order, more children than the page asked the store for, and a continuation token from the store
that repeats the one sent, are `listing.ErrInvalidPage`. A live page is a traversal, not a snapshot: a key added or removed while a level is paged
may or may not be in it.

### Lookups

A lookup has three answers: present, with the entry; absent; or unknown, with the reason. Absence is never the
fallback. On S3 a key is absent only when HeadObject finds no object and HeadBucket then shows the bucket is there.
Without list permission S3 answers a missing key with 403, not 404, so a 403 leaves the key unknown
(`listing.ErrAuth`), as do a missing bucket (`listing.ErrNotFound`) and a probe that fails.

A page needs `s3:ListBucket` on the bucket. A lookup needs `s3:GetObject` on the key, and `s3:ListBucket` to show a key
absent.

### Evidence and errors

Every answer carries its evidence: it is live, and was read between the call's start and finish, which it gives.
A walk that did not finish and a lookup left unknown have a nil `Evidence.Unlocated`, so their evidence never reads
as complete. No call has a time limit of its own: bound any call with a context deadline, and it returns
`context.DeadlineExceeded`, but for the one exception of a live walk ([Walks](#walks)).

A call that fails returns an error that `errors.Is` matches to one of the contract's classes, read from the failure
as Swath's command reads it for its outcome: `ErrAuth` for credentials that do not load or a refusal,
`ErrNotFound` for a bucket that is not there, `ErrInvalidRequest` for a request the contract refuses and for a
bucket that is there but in another region than the source's (the message names the bucket's region),
`ErrUnavailable` once the client's retries are spent (throttling included), `ErrInvalidPage`, `ErrInvalidToken` and
`ErrUnsupported`. A call whose context ends returns the context's error, but a live walk returns `ErrInvalidPage`
when entries a store handed on had already failed the walk's own check ([Walks](#walks)). A walk has two exceptions, which need not
match a class: an error your function returns, which `Walk` returns unchanged, and a panic in the walk's own
goroutines, which `Walk` recovers and returns as an error. A panic in your function is not recovered. Error messages
pass through Swath's redaction and carry no credential.

To count or trace the requests a call sends, put an `objfile.Observer` on its context (`objfile.WithObserver`), as
for dataset reads: every attempt, retries included, is reported to it, a page's and each of a walk's as a list
request and a lookup's HeadObject and HeadBucket as metadata requests.

For cloud requests, an observer's attempt error carries a failure class, the numeric HTTP status when
available, and a provider code or reason when Swath recognizes it. It omits response messages, reason phrases,
and other free-form provider diagnostics. Attempt and byte counts are unchanged.

## To move: docs/go/walk-a-source.md

### Walks

A walk hands a function of yours every object under a prefix, each once, in no order: the object at exactly the
prefix included, and the prefix taken literally, as for a page. It lists the prefix flat, one request per thousand
objects however deep their keys, and in parallel: workers list key ranges at once, and a range splits at a page
boundary while workers are idle, so a prefix that fits in one page is one request and only a larger one spreads.
`WalkRequest.Workers` says how many (64 when zero; 1 lists one continuation chain, never split). A Cloudflare R2
bucket is walked folder by folder instead ([below](#cloudflare-r2-and-other-s3-compatible-stores)). Each walk keeps its
own ranges; walks of one `Source` at once share its client and its request limits, nothing else.

Your function is called from the goroutine that called `Walk`, one batch at a time. A batch belongs to the walk
until the function returns: copy what you keep. A worker whose batch the function has not taken waits, so a slow
function slows the walk down, and an error from it stops the walk: `Walk` returns that error once the workers have
stopped, and calls the function no more. Every entry is checked before it reaches the function: inside the prefix,
no NUL byte in its key, and a size (an object S3 lists without one is `listing.ErrInvalidPage`, never a size of
zero). The ranges are checked too: no key range overlaps another, so no key reaches the function twice.

A walk sets no limit of its own. To stop one, cancel its context: `Walk` then returns the context's error, even
if the function took every batch, together with a `WalkSummary` that counts what the function took. A walk
returns `listing.ErrInvalidPage` instead when entries a store handed on had already failed the walk's own check,
whether before or after the context ended. Any other failure of a store once the context has ended still returns
the context's error. A walk that returns no error finished.

A walk that cannot read a place goes on past it and hands the function an `Unread` for it as it meets it, in a
batch of its own: the place's key and a `Reason` that `errors.Is` matches to one of the error classes. Only a local
walk has them (a directory it cannot open or read, an entry it cannot stat, a directory on another device): on an
object store a listing error ends the walk, a page whose client retries are spent included (`ErrUnavailable`):
where Swath's command asks such a page again, a walk does not, so a store that stops answering ends the walk
without a deadline of yours. `WalkRequest.RequeueExhausted` asks such a page again, after a backoff, until your
context ends: set it only when that context has a deadline. The walk keeps none of them once the function has taken it, however
many there are; `WalkSummary.Unread` counts them. `WalkSummary.Complete` says the walk read everything under its
prefix: it finished and handed on no `Unread`, and, over an inventory, the inventory's coverage is complete.

```go
walkCtx, cancel := context.WithTimeout(ctx, time.Minute)
defer cancel()
var objects, size int64
res, err := src.Walk(walkCtx, listing.WalkRequest{Prefix: []byte("logs/")}, func(b listing.WalkBatch) error {
	for _, e := range b.Entries {
		objects++
		size += *e.Size
	}
	return nil
})
switch {
case errors.Is(err, context.DeadlineExceeded):
	fmt.Printf("not finished in a minute: at least %d objects, %d bytes\n", res.Entries, size)
case err != nil:
	log.Fatal(err)
default:
	fmt.Printf("%d objects, %d bytes\n", objects, size)
}
```

The program is the s3 package's [`Example_walk`](../source/s3/example_test.go). A walk needs `s3:ListBucket` on the
bucket.

## To move: docs/go/summarize-a-walk.md

### Sum a walk as du does

The package `github.com/varveio/swath/reader/du` sums a walk's entries per requested key prefix by du's rules:
space on disk with directories' own blocks, and a file with several hard links once within each prefix that holds
any of its names. It lists nothing and imports only `reader/listing`. It is experimental, and `swath du` itself
does not use it ([the du tally](../reader/README.md#the-du-tally) has its counting rules).

```go
tally, err := du.New(du.Options{Prefixes: []string{"", "projects/", "projects/a/"}})
if err != nil {
	return err
}
_, err = src.Walk(ctx, listing.WalkRequest{}, func(b listing.WalkBatch) error {
	return tally.Add(b.Entries)
})
results := tally.Result() // one du.Totals per prefix, in the order requested
```

For every prefix, `Allocated` is a lower bound of `du -sB1` of the prefix on an acyclic traversal scope, also
after a walk stopped early. The walk covered a prefix when it returned no error, an inventory's walk reported
`WalkSummary.Complete`, and no `Unread` holds the prefix or lies under it. Where it did and `AllocatedMissing` and
`Unidentified` are 0, `Allocated` equals `du -sB1` with three differences: a directory on another
device counts its own blocks and not its contents (GNU `du -s` enters it, `du -sx` leaves out the mount point's
own blocks); the prefix's own directory counts only when its entry is fed, and a walk of the root hands on none,
so feed a `KindDir` at `""` with the root's blocks; and a same-device bind mount of an ancestor is a cycle that
Swath's walk enters and counts again, where GNU du skips it. Every bound and equality holds on acyclic traversal
scopes only, and on a tree that does not change during the walk.

### Draw the view as `swath du` does

The package `github.com/varveio/swath/reader/du/tree` draws [the view](totals.md#the-view) of `swath du` from
totals the program holds, live or from an inventory, and `swath du` draws its own with it. `Select` chooses the
rows, at most as many as asked for, from a `Tree` (the total and its prefixes and objects, each with its bytes,
objects, children and newest time); `Render` writes them for a width, with color or without, and with the
program's own columns: a heading, an alignment and one formatted cell per row, a `(N more)` row's included or left
empty. It imports only the standard library and `golang.org/x/text`'s width tables, and is experimental.

```go
rows := tree.Select(&tree.Tree{Total: total, Nodes: nodes}, 20)
cost := tree.Column{Heading: "cost/mo", Align: tree.Right}
for _, r := range rows {
	cost.Cells = append(cost.Cells, monthly(r.Bytes)) // a fold's cell: what it holds
}
err := tree.Render(os.Stdout, tree.Layout{Label: "s3://bucket", Width: width}, rows, cost)
```

As the width shrinks, the bar goes, then the share, then the date, then the program's columns from the last to
the first; the size, the count and the path stay, a path cut in the middle. The package's documentation says how
a `du.Totals` becomes a node and why the totals must add up (a hard-linked file with names under two prefixes
is counted under one of them), and its example draws a column.

## To move: docs/go/object-stores.md

### Cloudflare R2 and other S3-compatible stores

`s3.Options.Compat` (`source.Options.S3Compat`, `--s3-compat` in the command) names the S3-compatible store the
bucket is on. `CompatAuto`, the zero value, reads the endpoint's host name: an `r2.cloudflarestorage.com` endpoint
is Cloudflare R2, a `backblazeb2.com` one Backblaze B2, any other S3. Give `CompatR2` for R2 behind a custom domain
or a proxy, `CompatB2` for B2 behind another host name. A value that names no store is
`listing.ErrInvalidRequest`. A refresh lists the bucket as the source's walk does.

R2 does not list keys in byte order ([what was checked](sources/s3-compatible.md#cloudflare-r2)): a key that is a
proper prefix of others sorts among them (`a.jpg` after `a.jpg.orig`, a folder's marker `d/` after `d/0`), and keys
sort by their Unicode NFC form. What differs from S3 there:

- **Pages.** A level that one answer of R2 holds (up to 1,000 entries) is sorted into byte order, and while a level
  is sorted each of its pages reads it whole again. A longer level is paged in R2's order and checked, and is
  `listing.ErrUnsupported` from the page where it shows R2's order: sorting each page cannot make byte order
  across pages.
- **Walks.** A walk lists the prefix folder by folder, as `swath list` does there (`--s3-listing tree`): each
  folder read whole by continuation tokens and sorted, never from a start key in R2's order, and its folders
  listed in parallel by `WalkRequest.Workers` (1 reads one folder at a time). Every key reaches your function once.
  A folder is held in memory while it is read: up to 64 MiB of entries for one, 256 MiB for the folders being read
  at once. A folder past either bound is `listing.ErrUnsupported`, not `listing.ErrUnavailable`: the store
  answered, and asking again reads the same folder; fewer `Workers` read fewer folders at once. `CompatS3` or
  `CompatB2` on an R2 host would walk by key ranges, which can miss keys there without an error, and is
  `listing.ErrUnsupported`.

### Azure Blob Storage

`azblob.Open` takes the account and the container:

```go
src, err := azblob.Open(ctx, "exampleaccount", "logs", azblob.Options{})
if err != nil {
	log.Fatal(err)
}
defer src.Close()
```

The rest is as on S3: the same `Page`, `Lookup`, `Walk` and `Close`, checks, tokens, evidence and error classes. The
package's [`Example`](../source/azblob/example_test.go) is the whole program. `azblob.Options` takes an endpoint that
replaces `https://ACCOUNT.blob.core.windows.net` (Azurite, say), unsigned access to a public container and the same two
request limits; credentials otherwise come from the environment, as for the command: `AZURE_STORAGE_SAS_TOKEN`, else
`AZURE_STORAGE_KEY`, else Entra ID ([Authentication and permissions](sources/azure.md#authentication-and-permissions)).
`Open` sends nothing.

What differs from S3:

- **Order.** Azure lists a level in UTF-16 order, not byte order: names at U+10000 and above (emoji, say) come before
  those in U+E000..U+FFFF (fullwidth forms). An account with a hierarchical namespace lists in that namespace's own
  order, which puts `a/` before `a-b`. A level that one answer of Azure holds (up to 5,000 entries) is sorted into
  byte order, and while a level is sorted each of its pages reads it whole again. A longer level is paged in Azure's
  order and checked, and is `listing.ErrUnsupported` from the page where it shows a key out of byte order: sorting each
  page cannot make byte order across pages.
- **Hierarchical namespaces.** The library pages, looks up and walks a hierarchical namespace (walks below). Azure lists each directory as a prefix and
  as a blob marked `hdi_isfolder=true`; a page has it once, as the prefix, and a lookup of the directory's name answers
  present with the prefix's entry. A level longer than one answer that holds a directory is `listing.ErrUnsupported`.
  User metadata can mark a flat namespace's blob the same way, so the first marked blob makes the source ask the
  account's namespace, as the command's admission does (Get Account Information, then the Data Lake host), once:
  in a flat namespace a marked blob is an object like any other, and where the namespace cannot be read (an
  anonymous caller on an endpoint other than Azure's own, say) a page holding one is `listing.ErrUnsupported` and a
  lookup of one unknown.
- **Lookups.** A key is absent only when Get Blob Properties finds no blob and a listing of the container then
  succeeds; a 403, a missing container (`listing.ErrNotFound`) and a failed listing leave it unknown. A page needs
  permission to list the container's blobs; a lookup needs permission to read the blob's properties, and to list to show
  a key absent. A request is reported to an `objfile.Observer` as a list request (List Blobs, the probe included) or a
  metadata request (Get Blob Properties, and the namespace's calls, unnamed).
- **Walks.** Each walk first asks the account's namespace as the command's admission does (the same calls, and where
  they cannot tell, one listing that looks for a directory), and lists it as `swath list` does. A flat namespace's
  ranges are listed in byte order whatever order Azure lists in. A hierarchical namespace is walked directory by
  directory, each directory's subdirectories handed to other workers; `WalkRequest.Workers` of 1 lists one directory
  at a time, not one continuation chain. Its prefix must be `""` or a directory's key, names that are not empty, each
  followed by `/`; any other is `listing.ErrInvalidRequest`, never matched within a name. A directory's walk hands on
  the directory's own row first (the container has none), and walks nothing, with no error, when no directory has that
  name. A directory is an object entry keyed with its trailing `/`, with the size and times its listing gives it, as
  an inventory of the namespace holds it. With `source.Options.AzureRefuseHNS` a hierarchical namespace, or one the
  calls cannot read, is `listing.ErrUnsupported` before any listing, in 0.5.0-rc.1's words, which say "only flat
  accounts are listed", as `--azure-refuse-hns` refuses it.

### Google Cloud Storage

`github.com/varveio/swath/source/gcs` opens a Google Cloud Storage bucket as a `Source`, with the same pages, lookups,
walks, tokens, evidence, error classes and observer as S3 (the package's [`Example`](../source/gcs/example_test.go)):

```go
src, err := gcs.Open(ctx, "example-bucket", gcs.Options{})
```

`gcs.Options` takes a JSON API endpoint (an emulator's or a proxy's), a credentials file, anonymous access to a
public bucket, the project billed for a requester-pays bucket, and the same two request limits as S3. Credentials
otherwise come from Application Default Credentials, as for the command
([Authentication and permissions](sources/gcs.md#authentication-and-permissions)). What differs from S3:

- A page is one `objects.list` with the delimiter `/`. GCS may answer with a page that holds nothing and still
  carries a token: the level goes on. A zero-length object whose name ends in `/`, such as a folder placeholder,
  is an object like any other: in a page of its own prefix it is the `Self`.
- A lookup reads the object's metadata (`objects.get`). GCS answers a missing object and a missing bucket with the
  same 404 with reason `notFound`, so after one the lookup reads the bucket's (`buckets.get`), and the key is absent
  only when that succeeds. A 403 to either, a 404 without that reason, a missing bucket (`listing.ErrNotFound`) and
  a probe that fails leave the key unknown.
- A walk's ranges are `objects.list` bounded by `startOffset` and `endOffset`. The client reads an object listed
  without a size as size zero, as a page does: a walk cannot refuse it as on S3.
- A page and a walk need `storage.objects.list` on the bucket. A lookup needs `storage.objects.get`, and
  `storage.buckets.get` to show a key absent: without it a missing key is unknown (`listing.ErrAuth`).
- A token is bound to the bucket and the endpoint it is read through; the billed project is not part of it.
- The observer sees a lookup's `objects.get` and `buckets.get` as metadata requests, the bucket's with an empty
  name.

### Vercel Blob

`github.com/varveio/swath/source/vercel` opens a Vercel Blob store as a `Source`, with the same pages, lookups,
walks, tokens, evidence and error classes as S3 (the package's [`Example`](../source/vercel/example_test.go)):

```go
src, err := vercel.Open(ctx, "store_AbC123xyz", vercel.Options{})
```

The store is its ID as Vercel shows it, `store_` and letters and digits; `source.Open` takes it as
`vercel://store_ID`. The token is the store's read-write token, `vercel.Options.Token` or else
`BLOB_READ_WRITE_TOKEN`, as for the command ([Vercel Blob](sources/vercel.md)). A token that is missing, is not a
read-write token or is another store's is `listing.ErrAuth` from `Open`, before any request. `vercel.Options` takes
the same two request limits as S3; the endpoint is fixed, and `source.Options` fields other than the limits are not
read. What differs from S3, none of it yet checked against a live store, only against a fake of the list API:

- **Order.** Vercel documents no order for its folded listing. A level that one answer holds (up to 1,000 entries,
  blobs and folders) is sorted into byte order, and while a level is sorted each of its pages reads it whole again.
  A longer level is paged in Vercel's order and checked, and is `listing.ErrUnsupported` from the page where it
  shows a key out of byte order: sorting each answer cannot make byte order across answers. Each request asks for
  1,000 entries, so a cursor is only ever sent with the limit it was issued for.
- **Lookups.** Vercel reads a blob's metadata by its URL, not its pathname, so a lookup lists the folded level with
  the key as the prefix, answer by answer, until a blob of exactly that pathname comes: present, or absent once the
  level ends. A folder of the key's name with a `/`, or a blob whose name only begins with the key, is not the key. A
  key that begins many names (`a` beside `a0`, `a1`, ...) reads every answer of them before it is absent. A refused
  token leaves the key unknown (`listing.ErrAuth`), as does a missing store (`listing.ErrNotFound`).
- **Walks.** A walk is the command's folder walk: each folder is read whole, checked and sorted, its child folders
  listed in parallel, `WalkRequest.Workers` at once (4 when zero, the command's default). A folder that would stage
  more than the walk's bounds (64 MiB, 256 MiB across the folders being read) is `listing.ErrUnsupported`.
- **Pages, lookups and walks** send folded list requests, which the observer sees as list requests. The token
  grants read-write access; the source only lists.

## To move: docs/go/local-directories.md

### A local directory

`github.com/varveio/swath/source/local` opens a directory as a `Source` on Linux, macOS and Windows. The program opens the
directory and hands `local.Open` the open file, so the source keeps reading that directory even once its
path names something else. Use `local.OpenDirectory` to select it by absolute path. The opener checks each
component and refuses symbolic links. On Windows it accepts drive-rooted and UNC share paths. It crosses a mount point
only after identifying a local volume from the mount point's handle. It then opens the volume GUID root from the
reparse payload and verifies that the resulting handle names that root. It refuses remote mount points and mount
points whose origin it cannot verify with `listing.ErrNotDirectory`.

The caller closes the returned file. For traversal without enumeration access, use `local.OpenSearchDirectory`.
Both openers refuse dot and dot-dot components. Use `errors.Is` with `listing.ErrInvalidRequest` for invalid
paths, `listing.ErrNotDirectory` for files and refused links, and `listing.ErrLink` to distinguish refused links.
On unsupported platforms the error matches `listing.ErrUnsupported`. Native errors such as `os.ErrNotExist`
and `os.ErrPermission`, and context errors, remain testable.

```go
ctx := context.Background()
root, err := local.OpenDirectory(ctx, "/srv/data")
if err != nil {
	log.Fatal(err)
}
defer root.Close() // after the source's Close
src, err := local.Open(root)
if err != nil {
	log.Fatal(err)
}
defer src.Close()

req := listing.PageRequest{Prefix: []byte("logs/"), Limit: 100}
for {
	page, err := src.Page(ctx, req)
	if err != nil {
		log.Fatal(err)
	}
	for _, e := range page.Entries {
		fmt.Println(e.Kind, string(e.Key))
	}
	if page.Next == "" {
		break
	}
	req.Token = page.Next
}
```

The same program is the package's [`Example`](../source/local/example_test.go), which the tests compile on Linux
and macOS. On Windows, open the directory with `CreateFile`, including `FILE_FLAG_BACKUP_SEMANTICS` and
`FILE_FLAG_OPEN_REPARSE_POINT`, and wrap the handle with `os.NewFile`. Swath refuses a reparse-point root and
opens each component below the root by handle. Junctions, volume mount points and other reparse points are
never followed.

Live lookup, page and walk entries report modification times in UTC at the filesystem's precision.
Saved dataset timestamps have microsecond precision.

`local.ReadRootFacts(ctx, root)` borrows the open directory and reads its device and its own allocated
bytes. Each field is independently optional. The device uses the same identifier as `listing.Entry.Device`.

The program owns the directory: it keeps it open until the source's `Close` returns, and `Close` does not close
it. Keys are relative to it. A page's prefix is `""` for the directory itself or a directory's key, such as
`logs/2026/`, which ends in `/`; a lookup's key names an entry of any kind, `logs/a.gz` or `logs`. What the
library guarantees:

- **Descriptor-relative, never followed.** Each page and lookup opens what it reads relative to the program's
  directory, one name at a time, never following a symbolic link, and checks each directory it opens against
  the device of the program's directory. A symbolic link is listed as an entry of kind `symlink`. A call holds
  at most two descriptors at once and none once it returns; a source keeps nothing open between calls and is
  safe for concurrent use.
- **A page is one directory level, in byte order of keys.** Each entry has its kind (`dir` for a subdirectory,
  keyed with a final `/` as in `logs/2026/`, `file`, `symlink`, `other` for a FIFO, socket or device, or
  `unknown` when its stat fails) and what `lstat` gives of it: size, space on disk, modification time,
  device, inode and link count. The prefix's own directory comes back as the `Self` of the level's first page,
  beside its children: `Limit` bounds the children only. A directory on another device (or another macOS volume) is listed like any
  other, and a page of it fails with `listing.ErrOtherDevice`.
- **Pages continue by key.** A token resumes the level after the last key it read, so a directory that changes
  between pages repeats no key, keeps byte order across pages and skips no name that stayed; a name added
  after the last key read comes in a later page, one removed does not. It is bound to the directory's device
  and inode and to the prefix. A page reads its whole directory, again for each page, but holds only the names
  that may still be on it, so its memory follows the request's `Limit`, not the directory's size; its time
  follows the directory's size. A context deadline bounds the reading.
- **Failures in their class.** A prefix that is not there is `listing.ErrNotFound`; one naming something other
  than a directory, a symbolic link included, `listing.ErrNotDirectory`, and so is one with a symbolic link on
  the way, which is not followed: not reached, never absent. A refusal is `listing.ErrAuth`, a name too long for
  the system `listing.ErrUnsupported`, an I/O error `listing.ErrUnavailable`. A message names where a call
  failed by its depth below the directory and by the program's own key, never by more of a path.
- **A lookup is absent only when shown.** `ENOENT` or `ENOTDIR` at the key, or at a directory on the way that is
  no symbolic link, is absent; a symbolic link at the key is present, as itself; a key naming a directory
  answers with its directory key (`logs` with `logs/`). A symbolic link or another device on the way, a refusal,
  a name too long and an I/O error leave the key unknown: it was not reached, and its `Reason` has the class a
  page through the same place fails with (`listing.ErrNotDirectory` past a symbolic link).
- **Names are bytes.** A key is any bytes but NUL, so a name that is not valid UTF-8 pages and is looked up
  like any other.
- **A walk is the command's walker.** A walk takes `""` or a directory key, ending in `/`; any other prefix is
  `listing.ErrInvalidRequest`, never matched literally. It fails where a page of the same prefix fails, then hands
  on the directory's own entry (below the root) and lists what is under it with the parallel walker the command
  lists a tree with, by descriptor and following no symbolic link. On Linux and macOS it descends from the directory
  it opened for that entry, so a prefix renamed or replaced by a symbolic link during the walk does not mix two
  directories. Each directory's entries come unsorted and the batches in no key order. A directory it cannot open
  or read, an entry it cannot stat and a directory on another device (listed,
  not entered) reach your function as an `Unread` as the walk meets them. It has no depth limit, but no key longer
  than 32 KiB: such an entry, a directory with its subtree, is an `Unread` of class `listing.ErrUnsupported`. A walk
  changes no process-wide setting.

To count or trace a call's work, an `objfile.Observer` on its context is told of each page as one list request
and each lookup as one metadata request, named by the program's key.

#### Read the volume of an opened directory

Use a zero-value `local.VolumeProbe` and call `ReadVolumeID(ctx, root)` with a directory you already
opened. Keep the handle open during the call. The operation reads
filesystem metadata and returns a kind and a lowercase, hyphenated UUID when available.

Linux reports filesystem UUIDs for opened mount roots of whole ext4 and XFS filesystems with a matching
device UUID link.
macOS probes local APFS volumes. Windows reports the host-local volume GUID. An unavailable,
ambiguous, unsupported or denied observation returns a nil ID and a nil error. A canceled context
returns its error. Copied filesystems can share a UUID.

#### Read the stored name of an opened entry

`local.StoredName(ctx, entry)` borrows an opened file or directory and reads, from its handle, the basename its
directory stores for it, byte for byte. On Windows, a file opened as `foo.txt` and stored as `Foo.txt` is named
`Foo.txt`; a hard link is named by the link the handle was opened through. The name never comes from the path the
program opened. A volume root, which has no name, is `listing.ErrUnsupported`, and so is every call on Linux and
macOS, where a handle alone gives no trustworthy name. A failed read returns the native error, unless the context
is canceled before the call returns: cancellation always returns the context's error, even when the read also failed.

## To move: docs/go/refresh-a-prefix.md

### Refresh part of a saved listing

`github.com/varveio/swath/refresh` lists one part of a saved listing again, through the program's opened source,
and writes a new snapshot of the listing in which that part's rows are current: a directory of a local listing, or
a key prefix of an object store's (S3 and S3-compatible stores, Google Cloud Storage, Azure Blob, Vercel Blob). A refresh is a
listing of the prefix: the source is listed as `swath list` lists it, and the rows are written as `swath list`
writes a listing's parts. `Prepare` writes those parts and a complete manifest naming them beside the parts the
snapshot keeps, as row ranges of them (SeekParquet's row-range entries). No file of the listing changes, the
snapshot it started from still opens, and the new snapshot is not current until the program promotes it with
`SetCurrent` (or records its digest).
The saved listing is a local directory whatever its source. `Prepare`, `Current`, `SetCurrent`, `ClearCurrent` and
`Prune` run on Linux, macOS and Windows, for every source a listing lists there, and a snapshot they wrote opens with
`reader.OpenDirSnapshot` (or `reader.OpenDir` once `SetCurrent` promotes it) on every platform.

```go
// src is the listing's source: its root opened with local.Open, or its bucket opened with s3.Open,
// gcs.Open, azblob.Open or vercel.Open; base is the digest of the snapshot to build on.
cur, err := refresh.Current(ctx, ds) // "" when CURRENT does not exist yet
if err != nil {
	log.Fatal(err)
}
res, err := refresh.Prepare(ctx, refresh.Request{
	Source:             src,
	DatasetDir:         ds,
	BaseManifestSHA256: base,
	Prefix:             []byte("logs/2026/"),
	Emit:               emit, // may be nil
})
if err != nil {
	log.Fatal(err)
}
if err := refresh.SetCurrent(ctx, ds, res.ManifestSHA256, cur); err != nil {
	log.Fatal(err)
}
// OpenDir follows CURRENT; OpenDirSnapshot opens a specific snapshot by digest.
d, err := reader.OpenDir(ctx, ds, seekparquet.OpenOptions{})
```

## To move: docs/go/refresh-rules.md

The program makes one call for every source: `Prepare` reads the saved listing's schema and applies the key rule
of its kind.

| | A local directory | An object store's prefix |
|---|---|---|
| `Prefix` | a directory's key below the root, ending in `/`: `f/` | any non-empty UTF-8 key prefix: `logs/2026-11` or `logs/`; it need not end at a `/` (an Azure hierarchical namespace lists directories: there it ends in `/`) |
| Keys replaced (`Result.Replaced`) | the key `f` and every key that begins with `f/`; for each directory `p/` above it and below the root, the keys `p` and `p/`, which `Prepare` restates itself. Names that sort between them, such as `f.txt`, keep their rows | every key that begins with the prefix, one key range, and nothing else: no folder above it, no key without its trailing `/`. In an Azure hierarchical namespace the prefix is a directory, whose own row (`logs/`) is among them |
| Nothing there (`Result.Absent`) | nothing is at the directory's name: its keys are left empty, the directories above it still restated | no key begins with the prefix: the range is left empty. In an Azure hierarchical namespace, no directory of that name: one that is there and empty is not absent |
| The read | a lookup of each directory above, and of the directory; then the listing of what lies below it | the listing of the prefix, by the engine `swath list` uses for the store: key ranges, or folder by folder on Cloudflare R2 and Vercel Blob, or directory by directory in an Azure hierarchical namespace, after a lookup of the directory's own row, which the listing of a directory does not hold |
| Dated by | the whole read for the directory; each directory's own lookup for one above it | the listing |

- **A listing, of any size.** The listing runs in parallel (`Workers`, the source's default when 0: 64 for an
  object store, 4 for Vercel Blob) and its rows are put in key order as a listing's are, within `SortBuffer` bytes of memory (128 MiB
  when 0; `command.ListOptions.SortBuffer` is the same budget); rows past it are spilled into the listing's directory
  (`patches/.part-*-spill.tmp/`, as a listing spills into its dataset's own) and removed when the call returns. The parts are cut at a listing's default size, so a
  small prefix is one part and a large one several; a local refresh writes the rows of the directory and of those
  above it as a small part of their own. A prefix of one page costs one list request.
  The 64-worker default applies to S3, GCS and Azure.
- **The listing's rows.** Each row holds what the listing's row of the same entry holds. A local directory is
  listed at the saved listing's metadata tier (`extensions.swath.collected`), a symbolic link's target as `swath
  list` reads it when the listing collected `link_target`. For an object store the rows are the provider's own,
  with the optional columns the listing collected: S3's `owner_id` and `owner_display_name`
  (`--s3-fetch-owner`), Azure's `metadata`, `tags` and immutability columns. On Windows a listing reads a
  directory's times from its parent's entry, which NTFS brings up to date when a handle on the directory closes:
  a refresh taken straight after a change can hold a directory's earlier modification time, as a listing taken
  then does.
- **The directories above (local).** The row of the directory and of each directory above it is read by a lookup
  of its key from the source's root, each directory on the way opened by name from the one before it, never
  following a symbolic link and on the root's device. One above that is absent, not a directory or not reached
  fails the call (`refresh.ErrIncompleteWalk`) before the listing's cost is spent, and so does a prefix that names
  a file or a symbolic link. The listing then opens the directory from the root again: one renamed or replaced
  between its lookup and its listing is read as what its name then holds. A key is a listing's: where the
  filesystem resolves a name from another case or Unicode normalization (APFS, NTFS), a `notes/` whose directory
  is `Notes/` names nothing, so its refresh is `Absent` and writes no row under that spelling, and one above the
  prefix spelled otherwise fails the call; `Lookup`, `Page` and `Walk` on the source answer the same (absent, or
  `listing.ErrNotFound` for a prefix). A lookup on macOS reads the names of each directory on the way to check
  them. On Linux a directory with the casefold attribute is not checked.
- **What was read.** `Emit` (which may be nil) receives the entries read, in batches, serially and borrowed, the
  directory's own first for a local one, so the program counts what it needs from the same read the parts hold; a
  place the listing could not read comes as an `Unread`, in a batch of its own. An error `Emit` returns stops the
  call. Local modification times in `Emit` match the microsecond precision of the parts.
- **Only proven content.** A listing that failed, did not reach the end of its scope, could not read an entry or
  went on past a place it could not read, or whose row counts do not reconcile from the provider to the parts, is
  `refresh.ErrIncompleteWalk`: try again, or refresh a wider prefix. For an object store a page that failed, its
  retries spent, fails the listing rather than leaving its keys out. For a local directory a subdirectory that
  cannot be opened or lies on another device, an entry whose stat failed, and a symbolic link whose target the
  listing collected and the read could not read, make the refresh incomplete; an entry gone between its
  directory's read and its stat is left out, as a listing leaves it out.
- **Only a listing a complete read can replace.** `refresh.ErrIncompatibleDataset` refuses a saved listing in
  which a key the refresh did not find need not be gone, or whose rows a listing of the source does not
  reproduce:
  - of either kind: a listing of another kind of source; one whose coverage does not state its filters and
    exclusions; one that excluded a key the refresh would restate (an exclusion whose name was not UTF-8, which
    the manifest spells with U+FFFD, wherever its original bytes could lie); one whose manifest records no list of
    collected columns, or whose new manifest a reader would refuse at its default limits;
  - a local listing filtered by anything but `--one-file-system` (which a listing from a held directory keeps to
    as well), one whose metadata tier or columns a listing from a held directory does not read (the `names` tier
    everywhere, the `links` tier off Windows, the `statx` tier off Linux), or one whose scope is not the whole root;
  - an object store's listing filtered by anything; one of versions, generations or soft-deleted blobs
    (`--all-versions`); one that collected a column the store's listing does not read; one of another provider,
    bucket, or Azure account or container than `Source`, as its `source` records them; and one whose scope is a
    prefix that the request's does not begin with (a listing of `logs/` takes a refresh of `logs/2026/`, not of
    `data/`).

  A listing that stopped early or could not read some entries is accepted: the read is its prefix's whole content.
- **The listing's source.** A local listing records its root only as `source.uri`. When that is an absolute path
  that names a directory now, `Source` must hold that same directory, or the call is
  `refresh.ErrIncompatibleDataset`. A URI that is a label, as a held root's is, or a path no longer there checks
  nothing: that `Source` is the listing's root is then the program's to keep. An object store's listing does not
  record its endpoint: that an S3-compatible endpoint, an emulator's or a proxy's is the listing's store is the
  program's to keep.
- **Files named by their bytes, inside the dataset directory.** `DatasetDir` is opened once, and every read and
  write of the call goes through that open directory, but for the spill, which is made through it and then reached
  by the pathname the system resolves `DatasetDir` to (through any symbolic link, not as its text cleans),
  checked against the open directory before each use: renaming it during the call does not move the
  writes, and fails a call that has yet to start its listing or has rows to spill (on
  Windows the directory cannot be renamed while a call holds it), and a `manifests` or `patches` that is not a
  directory of its own (a symbolic link, or on Windows a junction) is refused. Each part is
  `patches/<sha256>.parquet` and the manifest `manifests/<sha256>.json`, each named by the SHA-256 of its bytes,
  written to a temporary file in its directory, synced, linked to its name without replacing anything (a hard
  link: the dataset directory's filesystem must have them, as NTFS does), and the directory synced (on Windows
  flushed, as `swath list` flushes the directories it writes), the parts before the manifest. A file already at
  the name must be a regular file holding the same bytes, which is then synced, or the call fails
  (`fs.ErrExist`). Two calls on one listing at once both succeed and may share a part. A failed call removes its
  own temporary files and its spill: a part it had installed stays, unreferenced, and if a sync after the
  manifest's link fails, the complete manifest is visible under its name though the call fails. A crash can leave
  temporary files and a spill directory (`.part-*.tmp`, `.manifest-*.tmp`) there.
- **Promoting a snapshot (`CURRENT`).** A dataset's `CURRENT` file holds 64 lowercase hexadecimal digits and a line
  feed (`\n`, SeekParquet SNAPSHOT-2), naming the snapshot `manifests/<sha256>.json` that default readers open.
  `refresh.Current(ctx, ds)` reads `CURRENT` without following symbolic links, returning `""` when `CURRENT` is
  absent and an error when it is malformed or not a regular file. `refresh.SetCurrent(ctx, ds, manifestSHA256,
  expectedCurrent)` acquires the dataset directory's exclusive lock (`.swath/lock`), verifies `manifestSHA256`
  through `reader.OpenSnapshot`, checks that `CURRENT` matches `expectedCurrent` (`""` requires `CURRENT` to be
  absent; a mismatch fails with `refresh.ErrCurrentChanged`, and a malformed or non-regular `CURRENT` is refused
  without modifying it), and atomically installs (hard link) or replaces (rename) `CURRENT` before syncing the
  dataset directory (SNAPSHOT-5, SNAPSHOT-6). When `manifestSHA256` is the digest of `manifest.json` itself (a
  rollback to the initial snapshot), `SetCurrent` durably installs `manifest.json`'s bytes at
  `manifests/<sha256>.json` before updating `CURRENT` so readers following `CURRENT` always find
  `manifests/<sha256>.json` (SNAPSHOT-2). Every referenced part's path (SNAPSHOT-1) and its presence and size on
  disk are checked, but only the patch parts new to `manifestSHA256` are synced: a part the snapshot
  `expectedCurrent` names at the same path and size was synced when `CURRENT` was set to that snapshot, so setting
  `CURRENT` after each new version opens only the parts the version adds, not those it keeps.
- **Clearing `CURRENT`.** `refresh.ClearCurrent(ctx, ds, expectedCurrent)` removes `CURRENT` under the same lock,
  so readers open `manifest.json` again, when `CURRENT` names `expectedCurrent` or is malformed (a regular file
  that names no snapshot, which `SetCurrent` refuses to replace), and syncs the dataset directory. A `CURRENT`
  already absent is no error; one that names another snapshot (any, when `expectedCurrent` is `""`) fails with
  `refresh.ErrCurrentChanged`, and one that is not a regular file is refused, both left as they are. It removes
  no snapshot or part: `Prune` removes what nothing kept names afterwards.
- **Reading a snapshot.** `reader.Open`, `reader.OpenDir`, `view.OpenDir`, `swath show` and
  `swath du --from-dataset` follow `CURRENT`: they open `manifests/<sha256>.json` verified against its digest, or
  `manifest.json` when `CURRENT` does not exist; a malformed `CURRENT`, missing snapshot or mismatched digest is
  refused without falling back to `manifest.json`. `reader.OpenSnapshot` and `reader.OpenDirSnapshot` open a
  snapshot by its digest (`manifest.json` explicitly when its bytes hash to it, otherwise `manifests/<sha256>.json`
  verified against `manifest.json`), and `view.Open` answers from any opened `Dataset`. An answer's evidence is the
  oldest window among the listing's and the refreshed ranges its keys touch, so a lookup or walk inside a refreshed
  directory or prefix is dated by that read. A question whose keys lie wholly in refreshed ranges is proven by
  those complete reads even where the listing had gaps elsewhere; its evidence narrows to its key or prefix with
  `Unlocated` 0 where the ranges hold every key that begins with it. Page tokens are bound to `manifest.json`: a
  token continues by key at a later snapshot, and one from another dataset is refused. `OpenSnapshot` and
  `OpenDirSnapshot` refuse a `manifest.json` that carries `initial_manifest_sha256` or `refreshed_ranges`.

#### Prune a listing's snapshots

`refresh.Prune(ctx, ds, keep)` removes from the listing in `ds` every later snapshot that neither `keep` nor
`CURRENT` names (by the SHA-256 that `Prepare` returned), every part under `patches/` that neither `manifest.json`,
`CURRENT` nor a kept snapshot names, and every temporary file and spill directory a preparation or `SetCurrent`
left that none of them names. `manifest.json` (SNAPSHOT-7), `CURRENT` and the snapshot it names (SNAPSHOT-8), and
every file they name, whatever its name, are never removed. `manifests/` and `patches/` go too when `Prune` leaves
them empty (one that holds a file `Prune` does not own, or one `manifest.json`, `CURRENT` or a kept snapshot names,
stays), so when `CURRENT` is absent `Prune(ctx, ds, nil)` leaves the listing as `swath list` first wrote it; a
program that retires a listing calls it before deleting the directory, without knowing any name inside it.

```go
if err := refresh.Prune(ctx, ds, []string{previous}); err != nil {
	log.Fatal(err)
}
```

- **Checked before anything goes.** `Prune` holds the dataset directory's exclusive lock (`.swath/lock`) to
  coordinate with `SetCurrent`. If `CURRENT` is present it is read first (a malformed or non-regular `CURRENT` is
  refused before anything is removed) and its snapshot is kept alongside `keep`. Each kept snapshot and `CURRENT`'s
  snapshot are opened first, as `reader.OpenSnapshot` opens them (and `manifests/<sha256>.json` is verified directly
  when `CURRENT` names `manifest.json`'s digest): a digest that is not 64 lowercase hex digits is
  `listing.ErrInvalidRequest`, and one that names no valid snapshot of this listing fails the call with nothing
  removed. A `manifests` or `patches` that is not a directory of its own (a symbolic link, or on Windows a junction)
  is refused, also before anything is removed.
- **Only its own names.** It removes `<sha256>.json` in `manifests`, `<sha256>.parquet` in `patches`, their
  `.manifest-*.tmp` and `.part-*.tmp` names (a preparation's temporary files, and its spill directory with what it
  holds), and leftover `.CURRENT.*.tmp` files in the dataset root; any other name is left, and so is a name of those
  forms that is, or holds, a part `manifest.json`, `CURRENT` or a kept snapshot names. Manifests go first, then
  parts, each directory synced after, so a crash leaves no kept snapshot naming a removed part; then leftover
  `.CURRENT.*.tmp` files and each directory left empty are removed and the dataset directory synced. Calling it
  again removes nothing more.
- **The program's part.** Keep every snapshot the program still records or may open; run no `Prepare`
  on the listing while `Prune` runs (a preparation's part may be removed before its manifest names it); and stop
  reading snapshots it removes (on Windows a file another program holds open without delete sharing cannot be
  removed, and the call fails). Linux, macOS and Windows, as `Prepare`.

## To move: docs/format/swath-metadata.md

- **The new manifest.** Its `extensions.swath` is the base snapshot's with `published_at` set to the call's time
  (`Result.PublishedAt`, exactly as written), `written_by` this build, the replaced key ranges added to
  `refreshed_ranges` (a later range replaces what it covers of an earlier one), each dated by the read that
  restated it, `initial_manifest_sha256` naming `manifest.json`, and no `committed_object_bytes`
  ([the `swath` extension](dataset.md#the-swath-extension)). `Result.Replaced` is the call's own ranges, as the
  manifest records them, for a program that measures what changed.

## To move: docs/go/run-the-command.md

### Run the command line

A program that needs a whole run, with its flags, output, progress files and exit codes, rather than one page or
lookup, can build the `swath` command line into its own binary. `command.Main(ctx, host, args, stdout, stderr)` runs one
command line (`args` without the program name) and returns its exit code; the `swath` binary is
`command.Exit(command.Main(...))` and nothing else. This package links the whole command, its providers and its
Parquet writer, which `Source` does not. Like the rest of the library it is experimental.

```go
command.Exit(command.Main(context.Background(), "example-host", os.Args[1:], os.Stdout, os.Stderr))
```

Call `Main` from a process dedicated to it, such as a child the host starts for one command line. It sets the
command's process-wide policy when it is called, never when the package is imported, and does not undo it when it
returns: the Azure SDK's own log is turned off, SIGINT, SIGTERM and SIGHUP (unless SIGHUP was ignored at start)
stop the run, SIGPIPE is ignored, and a run that a signal, `--max-duration`, `--stall-timeout` or
`--spill-wait-timeout` stopped and that has not finished stopping within the shutdown grace ends the process.
Cancelling `ctx` stops the run too, without that forced exit. Terminal detection (`--format auto`,
color, the live progress line) follows the `stdout` and `stderr` given to `Main`: a writer that is not an `*os.File`
is not a terminal. `command.Exit` ends the process as the binary does: on Unix, a run a signal stopped dies by that
signal.

`host` names the program this copy is built into (the binary passes `""`), and `--version` then says so. The version that
`--version`, the run report, the journal, Parquet `created_by` and the User-Agent give is Swath's own: the version
of the `swath` module the host requires, or `devel` for a local replacement or a workspace module, with no revision, unless
the host's build sets Swath's version or revision at link time.

## To move: docs/go/write-a-listing.md

### Run a listing from Go

`command.List(ctx, opts)` runs the work of `swath list` in the calling process from a `command.ListOptions` instead of
arguments: `Source` is the SOURCE operand, and each other field is the flag its tag names, with the meaning, values
and default `swath list --help` gives it. No field is parsed as an argument, so a source or a value that begins with
`-` is taken as it is. `List` goes through the code `Main` runs: the same rows, dataset, run report, progress file and
outcome. It returns a `ListResult` (completed, canceled or failed, with the class, cause and exit code `swath list`
would end with, [Exit codes](reference/exit-codes.md)) and, for a run that did not complete, a `*command.ListError`
that `errors.Is` matches to a stable reason, so a program branches without reading messages:

| Reason | When |
|---|---|
| `command.ErrOutputInUse` | another run, in this process or another, holds the output's lock; that run is left as it is |
| `command.ErrSourceNotFound` | the bucket, the container or the local root does not exist |
| `command.ErrSourceDenied` | the source refused the credentials or the access, or there were none, or the local root cannot be opened |
| `command.ErrUsage` | the options were refused before the run started (class `usage`, exit 2) |
| `context.Canceled`, `context.DeadlineExceeded` | the run stopped because `ctx` ended (its error is `ctx`'s error or cause), or `ctx` ended before the call got its turn: the result's `Status` is `ListCanceled`. A `ctx` that ends after the run failed otherwise, while the output is finalized or `Progress` runs, leaves a failed run failed |

A failure of the output (a bucket output that is not there, a directory that cannot be made) or of a file the run reads
besides its source (`--seed-from`, `--ca-bundle`) matches none of the source's reasons; a source's failure matches its
reason whether the output is a directory or a bucket. The error's text is the line
`swath list` prints and may change in any release.

```go
r, err := command.List(ctx, command.ListOptions{
	Source:   "s3://example-bucket/logs/",
	Output:   "/data/logs-inventory",
	Progress: func(p command.ListProgress) { log.Printf("%s: %d rows", p.State, p.RowsFetched) },
})
switch {
case errors.Is(err, command.ErrOutputInUse):
	// another run is writing there
case errors.Is(err, context.Canceled):
	// r.Resumable: swath resume can continue it
case err != nil:
	log.Fatal(err)
}
```

The package's [`ExampleList`](../command/example_test.go) is a whole program, which the tests run.

`Progress`, when set, is handed the run's progress (`ListProgress`, the fields of
[`progress.json`](watch-a-run.md)) at the progress file's cadence, from one goroutine at a time; a slow callback
misses the snapshots taken meanwhile and gets the latest, and holds up neither the progress file nor the stall
timeout. The callback samples on the tick the progress file is written, from its own snapshot. A run that started
hands it its final progress once the run has ended and its dataset, report and outcome are written, before `List`
returns; only that progress says `done` or `failed`. `List` waits for every call to return, and a call that calls `List` waits for the run that calls it to end, as
any other call does. The progress file is written as before.

Unlike `Main`, `List` sets no signal handling and no forced exit: the run stops when `ctx` ends, and `List` returns
once it has stopped and recorded its outcome. Like `Main` it turns the Azure SDK's own log off. Calls in one process
run one at a time: a call waits for the run before it, or for its own `ctx` to end, when it returns canceled and runs
nothing, as a call whose `ctx` had ended does. A panic out of `List` (from a `Stdout` or `Stderr`) leaves the next call
its turn. A process should not call `Main` and `List` at once. `Stdout` and `Stderr` take what the
command writes there (nil discards it), and a writer that is not an `*os.File` is not a terminal. For a run isolated
from the program, call `List` in a child process the program starts.

#### A directory the program holds open

`ListOptions.Root`, a `command.HeldRoot`, lists a local directory the program has already opened instead of a
`Source` path, on Linux, macOS and Windows. Exactly one of `Source` and `Root` is given, or the run is refused
(`ErrUsage`). The program opens `Dir` as described above, owns it and closes it after `List` returns.
Swath reads it as [`source/local`](#a-local-directory) does: every directory relative to the one above it, from
`Dir`'s descriptor or handle, one name at a time, never following a symbolic link or Windows reparse point
and never entering another device or volume (the manifest records `one_file_system`). It never opens `Dir`, `URI` or `Prefix` by a path, so a
directory, or a parent of it, replaced after the program's open is not what is listed, and nothing outside the tree
below `Dir` reaches the rows or the output's files.

```go
dir, err := os.OpenFile("/srv/volumes/v1/tenant/a", os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
if err != nil {
	log.Fatal(err)
}
defer dir.Close() // after List returns
r, err := command.List(ctx, command.ListOptions{
	Root:   &command.HeldRoot{Dir: dir, URI: "storage://v1", Prefix: "tenant/a/"},
	Output: "/data/inventory",
})
```

- **`URI`** is recorded as the manifest's `source.uri` (`source.kind` `local`) and the run report's
  `invocation.source`: a label only, never opened, statted or resolved. It may not be empty.
- **`URI` and `Prefix` must be valid UTF-8**, because the manifest's JSON records them as text. A `Root` without
  `Dir` or `URI`, or with a `URI` or `Prefix` refused here, is refused (`ErrUsage`) before anything is written, the
  requested `Report` included; the refusal never quotes `URI`, which may hold a secret no redaction knows of.
- **`Prefix`** is `""` or a directory key ending in `/` (no empty, `.` or `..` name, no NUL). Every row key is
  `Prefix` followed by the entry's path below `Dir`, the manifest records `scope.kind` `prefix` and `scope.prefix`
  `Prefix`, and `--include` and `--exclude` patterns match the key below it. An empty prefix is `scope.kind`
  `whole`, with keys relative to `Dir`. As with any local root, the dataset has no row for `Dir` itself at key `Prefix`.
- **What it could not read** is accounted for as for a `Source` path: a symbolic link is listed as itself, a
  directory that cannot be opened is listed without its subtree and counted in `coverage.unreadable`, and the
  dataset is then not complete (exit 3).
- **The output** may lie inside the tree, which then leaves it out (`coverage.exclusions`); `Dir` itself is refused
  as the output. A relative `Output` is made absolute once, from the working directory as `$PWD` names it, and that
  one path is checked, written and published. The caller must choose a destination other than an ancestor of
  `Dir` because Swath does not walk above the held directory to check its ancestors.
- **No resume.** A held-root run always returns `ListResult.Resumable == false`, so to retry, reopen the directory
  and call `List` with the new descriptor and `Overwrite: true`. Local listings keep no journal, so `swath resume`
  finds nothing to resume and opens no source ([stopping and resuming](resume-and-refresh.md#stopping-and-resuming)).

The command line has no form of it.

</details>
