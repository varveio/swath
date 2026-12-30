# reader

`github.com/varveio/swath/reader` adds swath's schema and metadata knowledge to
[SeekParquet](https://github.com/varveio/seekparquet). It opens a dataset, exposes its
metadata, checks its schema, and optionally decodes rows into concrete source types.
Reading, parallel scanning, aggregation and pagination belong to SeekParquet, reached
through `Dataset.SeekParquet()`.

These packages are part of the module `github.com/varveio/swath` and are versioned by its
release tag. They depend on SeekParquet and the standard library (and
package `du/tree` on `golang.org/x/text`'s width tables), and link no
cloud SDK and no other package of the module, the swath lister and objfile included: a program
that imports them builds none of those. The lister binds its producer
schemas to this module's registry (`internal/schema.Bind`), so writers and decoders
share the column names, types, nullability and version roles. The
[swath dataset profile](../docs/dataset.md) owns the data contract.

Require `github.com/varveio/swath` at a release (`go get github.com/varveio/swath@vX.Y.Z`) and import
`github.com/varveio/swath/reader`. In 0.4.0 and 0.5.0-rc.1 it was a module with tags of its own
(`reader/v0.4.0`); a program that required it drops that requirement
(`go get github.com/varveio/swath/reader@none`), or Go reports an ambiguous import. It is at version 0, with no
API compatibility promise: a minor release may change its API.

## Opening and metadata

`Open(ctx, src, opt)` takes `seekparquet.Source` and `seekparquet.OpenOptions`; `OpenDir(ctx, path, opt)` opens a
local directory. With `ManifestPath` and `SnapshotDigest` both empty, both follow `CURRENT`: SeekParquet opens the
snapshot `CURRENT` names (`manifests/<sha256>.json`, checking its bytes against that digest), or `manifest.json`
when `CURRENT` does not exist; a malformed `CURRENT` (`CodeInvalidCurrent`), missing snapshot
(`CodeMissingManifest`), or tampered snapshot (`CodeManifestMismatch`) is refused without falling back to
`manifest.json`. `OpenSnapshot(ctx, src, sha256, opt)` and `OpenDirSnapshot(ctx, dir, sha256, opt)` open the
snapshot whose manifest's bytes have that SHA-256 (64 lowercase hex digits): `manifest.json` (read explicitly,
without following `CURRENT`) when its bytes hash to it, otherwise `manifests/<sha256>.json` (through
`OpenOptions.SnapshotDigest`), such as one `refresh.Prepare` wrote, whose bytes SeekParquet checks against its
digest (`CodeManifestMismatch` otherwise) and whose `initial_manifest_sha256` must be `manifest.json`'s digest
(`SemanticError` of `KindMetadata` otherwise). `manifest.json` is the listing as first written: one with
`initial_manifest_sha256` or `refreshed_ranges`, such as a later snapshot copied over it, is refused the same way
whichever snapshot is asked for. `Open` and `OpenDir` verify no lineage and open the selected manifest as it is.
A zero `opt.Limits.ManifestBytes` is `Limits()`'s, which opens every manifest Swath writes: about 1.1 GiB, where
SeekParquet's default (64 MiB) refuses, for example, 30,000 parts of 1,024-byte keys. A program that opens a Swath dataset through SeekParquet directly
passes `Limits()` in `OpenOptions.Limits`.
`OpenDirSnapshot` opens its directory once and reads both manifests and every part through that handle until
`Close`, so a directory put at the path meanwhile is never read.
A missing `manifest.json`, or a snapshot whose manifest is not there, matches `fs.ErrNotExist` (preserving
SeekParquet's `CodeNoManifest` or `CodeMissingManifest` refusal); a malformed digest or a set
`OpenOptions.ManifestPath` or `OpenOptions.SnapshotDigest` is `seekparquet.ErrInvalidRequest`. All of them read
the manifest alone,
resolve its registered schema id and parse `extensions.swath`. A present extension
must have integer `version` 1, or 2 for a snapshot with a partial refreshed range (`MetadataVersion`,
`PartialMetadataVersion`): one without a `version`, or with any other, is a `SemanticError` of
`KindSchema` ("unsupported swath metadata version"), and a member of the wrong JSON type, or a partial range at
version 1, one of `KindMetadata`. Members swath does not define are ignored, and `Metadata.Manifest` keeps the manifest as
SeekParquet read it, so an informative member can be added under `version` 1. An absent extension leaves
`Metadata.Swath` false: `Open` alone does not prove that swath wrote a dataset. Unknown schema ids are refused.

`Dataset.Metadata()` returns a copy of the parsed publication time, source, scope,
coverage (its filters as `Filter`s), what the listing collected (`Collected`), committed object bytes and, for a local source, the filesystem's space. Missing members remain nil: unknown is distinct
from zero, false or empty. The application decides whether the source, scope, filters,
exclusions, completeness and freshness suit its purpose.

`Dataset.SeekParquet()` is borrowed; `Dataset.Close()` closes it and its part handles.
A caller-supplied Source must stay usable until Close and remains caller-owned.
Use SeekParquet's types and errors directly; this module does not re-export them.

## Schema checks and concrete decoders

`Dataset.CheckSchema(ctx)` checks the manifest's key column and uniqueness against
its schema spec, verifies every part through SeekParquet, then checks each part's
columns from the verified footer. Registered columns must be top-level and
non-repeated, with the declared physical/logical type and requiredness, and every part
has every registered column. Unknown extra columns are ignored. This checks
neither every row's values nor part digests.

`Schema(id)` returns a copy of a schema spec, including its `EntryModel` (`EntryObject`, `EntryLocal` or
`EntryTree`), canonical `SourceKind` and `RowsAreCurrentObjects()` (true only for current-object schemas, where
the manifest row count equals the object count); `SchemaIDs()` lists the registered ids.
`SchemaSpec.Column(name)` looks up a column, and `ColumnNames()` gives the projection
for its concrete decoder:

| Schema | Decoder | Result |
|---|---|---|
| `swath/s3-objects/v1` | `DecodeS3Object` | `S3Object` |
| `swath/s3-versions/v1` | `DecodeS3Version` | `S3Version` |
| `swath/gcs-objects/v1` | `DecodeGCSObject` | `GCSObject` |
| `swath/gcs-generations/v1` | `DecodeGCSGeneration` | `GCSGeneration` |
| `swath/vercel-objects/v1` | `DecodeVercelObject` | `VercelObject` |
| `swath/azure-objects/v1` | `DecodeAzureObject` | `AzureObject` |
| `swath/azure-versions/v1` | `DecodeAzureVersion` | `AzureVersion` |
| `swath/local-entries/v1` | `DecodeLocalEntry` | `LocalEntry` |
| `swath/hdfs-entries/v1` | `DecodeHDFSEntry` | `HDFSEntry` |
| `swath/external-entries/v1` | `DecodeExternalEntry` | `ExternalEntry` |

Each decoder takes a `seekparquet.Row` projecting its schema's columns. Nullable
fields become pointers; null becomes nil. Required fields
remain values; times are UTC. Byte fields share the owning row's memory. Every
result embeds `Position` (key and equal-key offset); `Position.Cursor()` returns an
owning `*seekparquet.Cursor` for continuation. Concrete decoders preserve source
fields, including local kind/link target and Azure storage class (its access tier).

An unprojected column, forbidden absence or wrong value type returns `ErrSchema`;
a null required value returns `ErrRow`. Decoders do not impose application rules
such as nonnegative size, accepted timestamp years, local kind selection or class
mapping. `SemanticError` identifies its `Kind`, column and, when decoding, position.
`ErrSchema`, `ErrMetadata` and `ErrRow` are `errors.Is` targets. `IsRefusal` recognizes
semantic errors and SeekParquet refusals; other errors retain their original identity.

## Reading through SeekParquet

Use `Dataset.SeekParquet()` for `Rows`, `List`, `Plan` and `Plan.Scan`,
[`Plan.ScanParallel`](https://pkg.go.dev/github.com/varveio/seekparquet/go#Plan.ScanParallel),
`PlanRows` and [`FoldRows`](https://pkg.go.dev/github.com/varveio/seekparquet/go#FoldRows).
Project named columns explicitly. Borrowed batches avoid row materialization;
concrete decoders are optional helpers when owning Go values are useful.
[example_test.go](example_test.go) opens and checks a local dataset, scans it with
`DecodeLocalEntry`, and lists it by delimiter; `go test ./...` runs both examples.

A page of a delimited listing is a `List` with a `Limit` one above the page size: keep the page, and
continue from the `Cursor` of its last entry kept; an entry beyond the page means another follows, and
it also ends the row span (`ListEntry.Rows`) of the page's last common prefix. A common prefix's span
holds the rows the listing selected under it, the whole prefix unless a cursor inside it or an `End`
clips it; once both its ends are known, it can be counted or reduced without listing it again. Counts include every
selected row, including directories and versions. `PlanRows` on one span with no columns, then
`Plan.Count`, counts it with no value reads; the count is exact only when every part it covers has been
checked. `FoldRows` reduces spans with the caller's `Fold`, which filters and sums in its `Add`, so the
caller decides how null and absent values count. `FoldOptions.CheckKeys` requests selected-key
validation. `ValueBudgetBytes` zero is unlimited, and a positive budget bounds the unique compressed
value extents, dictionaries included, admitting each span whole; for browsing, a caller-selected budget
such as 4 MiB. Inspect each result's status before its value. Key selections become spans through
`Plan` and `Plan.InputRowSpans`. The SeekParquet API owns execution, borrowed lifetimes, cancellation
and exactness.

A span with an unknown boundary is not an input: `PlanRows` and `FoldRows` refuse it with
`ErrInvalidRequest` before any read, and `CheckKeys` does not resolve it. Resolve the boundary with
`Plan` over the corresponding key selection, which may read storage, or report the result unknown
without folding. A span with known boundaries over a part no read has checked is another case: its
`Plan.Count` is inexact, and its fold is `FoldUnknown` unless `CheckKeys` checks its keys.
Value-only reads do not certify the keys they did not read; request `CheckKeys` when that matters. For
a local dataset, every count includes a directory's own row (a prefix `d/` includes its row `d/` once;
the root has no row), and a sum of `size` that does not test `kind` gives entry bytes, directories' own
`st_size` included; test `kind` in the fold for files-only totals. Under `--metadata names` sizes are
null, so count the null and absent values before calling a sum complete.

A row's offset is its zero-based position among the rows of its key. A row cursor
`(key, offset)` continues after that row: at offset + 1 of the same key, then at the next key
([SeekParquet PAGE-1](https://github.com/varveio/seekparquet/blob/go/v0.4.0/spec/format-1.md#page-1)).
A cursor is always a row's: `Cursor{Key: k}` is the cursor after row 0 of `k`, not "after key
`k`". To skip every row of `k`, use an exclusive key bound (`seekparquet.Span` with `Start` = `k`
and `StartExclusive`), which also skips the rest of a versions group. An offset is valid only
for the same immutable dataset and is not a durable version id.

Storage owns caching and physical concurrency. To bypass objfile's byte cache for a
bulk operation, pass `objfile.WithCacheMode(ctx, objfile.CacheBypass)` to both planning
and execution, including exact-row reads. Browse calls use the policy supplied by
their caller. SeekParquet's `ReadStats` measures logical work; storage observers
measure physical requests.

### Version roles

`VersionSpec`, carried by `SchemaSpec.Versions`, is the public description of a versions schema's column roles.
Generic version consumers, including the lister's text output, version counts and per-prefix totals, use these
roles. The typed reader decoders still read their schema's named columns. The zero value means the rows are not
versions (every current-object schema). Otherwise the schema's keys repeat (`UniqueKeys` false), `ID` and `Latest` are set:

| Role | Column | Meaning |
|---|---|---|
| `ID` | STRING, or signed INT64 read in decimal; nullable | the version's identifier |
| `Latest` | required BOOLEAN | true on the key's latest row |
| `DeleteMarker` | required BOOLEAN; optional role | true on a delete marker (no object and no bytes); a schema without the role has no delete markers |

`swath/s3-versions/v1` declares `{ID: "version_id", Latest: "is_latest", DeleteMarker: "is_delete_marker"}` and
`swath/gcs-generations/v1` `{ID: "generation", Latest: "is_latest"}`. A row is current when it is latest and
not a delete marker, noncurrent when neither. `swath/azure-versions/v1` declares `{ID: "version_id", Latest:
"is_latest"}` and includes versions, snapshots and soft-deleted blobs; interpret its additional fields with the
Azure versions schema in the [dataset profile](../docs/format/schemas.md#schema-registry).

## The listing contract

The package [`github.com/varveio/swath/reader/listing`](listing/doc.go) holds the contract of the questions swath
answers about a listed location, from a live source (package `github.com/varveio/swath/source` in the root
module, [the Go library](../docs/library.md)) or from an opened inventory: Page (the next children of a
prefix), Lookup (what is at exactly one key) and Walk (every entry under a prefix), and an inventory's Scan (the
next entries under a prefix, flat and in key order, after a key) and Summarize (count, bytes, space on disk and
newest change under each of several targets, and, asked for a `Split`, the same totals for each storage class or
size band). It defines their requests and results, the
common `Entry`, the `Evidence` every answer carries (its acquisition interval, scope and unlocated gaps), the
`Unread` places a live walk could not read, and the error classes. No call has a time limit of its own: a context
deadline bounds it.
It holds types only, imports nothing beyond the standard library, and its API is experimental: it may change in
any release.

## The inventory view

The package [`github.com/varveio/swath/reader/view`](view/doc.go) answers those questions from an opened
dataset. `view.OpenDir(ctx, dir)` opens a local dataset directory at its current snapshot (following `CURRENT`, as
`reader.OpenDir` does), checks its parts' schemas and returns the
inventory, which `Close` closes; `view.Open(d)` takes a `Dataset` the caller opened and owns, and reads nothing. Both
refuse a dataset of versions, whose keys repeat, and one whose manifest records no scope, with
`listing.ErrUnsupported`. `Page` is SeekParquet's delimited `List`, with opaque tokens bound to the manifest
digest (that of the dataset's `manifest.json`, `initial_manifest_sha256`, on a later snapshot, so a token continues
by key from one snapshot to a later one) and the prefix, or, where a token cannot be kept, continued after a
child's key (`PageRequest.After`). Each child prefix or directory carries in `SubtreeEntries` how many entries the
inventory lists under it, where listing the page established that (nil is unknown, never zero), and a child prefix in
`Self` the object at exactly its key, checked as any entry is; neither costs a read. `PageRequest.OmitValues` reads
keys and kinds alone, to count a level's names or collect its child prefixes. `Lookup` reads the key's row; `Walk` is a range scan, in parallel
shards unless `Workers` is 1, handing each shard's batches to `emit` from its own worker when the request sets
`ConcurrentEmit`;
`Scan` is a page of that walk in the dataset's key order, unsigned byte order of the raw keys: SeekParquet's `Rows`
over the prefix's span from the first key after `After`, or past every key that begins with it with `AfterSubtree`,
so that a page costs one seek and `Limit` rows and one more however far into the prefix it starts (a page that finds no entry in a local directory also looks the directory up). Its `Next` is the
key to continue after, empty on the last page, which also carries the places a walk would hand on as `Unread`; a
caller skips a subtree, such as a nested mount's directory, by scanning after its key with `AfterSubtree`;
`Summarize` reads the entries at its targets' keys, then counts its subtree targets' rows in one
`FoldRows` call, checking their key order: to size a page's child folders, summarize its `KindDir` and
`KindPrefix` entries as subtree targets. With `SummaryOptions.Split` it also gives each target's `Groups`: its
totals by storage class, by size band (how many entries and bytes lie in each band `SizeBounds` marks), or by both,
which recombine to the target's totals. A byte total is nil when a counted entry lacks its value or the sum
overflows; beside it, `KnownBytes` and `KnownAllocatedBytes` add the values the entries have, `SizeMissing` and
`AllocatedMissing` count the entries without one, and `BytesOverflow` and `AllocatedOverflow` tell an overflow from a
missing value. `SummaryOptions.OmitNewest` leaves every `Newest` nil, and the fold then reads no modification time.
`SummaryOptions.CountFolderMarkers` also counts, in `FolderMarkers`, the counted objects whose key ends in `/` and
whose size is 0, which the fold then reads the keys' values to find; a local inventory has none.
`SummaryOptions.TrustKeyOrder` leaves the keys unread that a count otherwise reads only to check them, which can be
most of the bytes it reads where keys compress badly: the manifest, footers and values are still checked, but a
dataset whose keys are out of order can then give wrong totals instead of an error, unless an earlier read checked every
key.
`SummaryOptions.Workers` bounds the fold's workers, each of which decodes its own pages; zero is one for each processor.
A local or tree inventory (`swath/local-entries/v1`, `swath/hdfs-entries/v1` and `swath/external-entries/v1`) has no storage class; a tree inventory also has no space on disk (`AllocatedBytes` and `KnownAllocatedBytes` are always nil, even when zero entries are counted) and no local mount boundaries. A walk or summary sets no limit: a caller stops it by cancelling
its context. An object store's prefix may be any key prefix; a local or tree one is empty, the inventory's own prefix scope, or a
directory key, and a local or tree inventory has no row for its root. On `swath/external-entries/v1`, hard links decode as `listing.KindHardlink` with zero logical bytes and their `LinkTarget` preserved without dereferencing, and implicit parent directories without rows of their own appear as `listing.KindDir` children in `Page`.

Every answer's `Evidence` comes from the manifest and never widens it: the listing's interval, or on a refreshed
snapshot (a manifest whose `extensions.swath.refreshed_ranges` records key ranges a program listed again) the oldest
interval among the listing's and the refreshed ranges the answer's keys touch, its scope, and its
count of unreadable entries as `Unlocated` only when
the listing reached the end of its scope with no filter and no exclusion. A key is absent only inside the scope
and when `Unlocated` is 0, never at or under a local entry of unknown kind (`listing.KindUnknown`, which may be a
directory the listing did not read), and never below a symbolic link, which no listing follows (unknown, with
`ErrNotDirectory`); a question outside the scope is unknown (`ErrOutOfScope`). On a refreshed snapshot whose listing
proves nothing absent, a question whose keys (a lookup's or exact target's key and its directory spelling, `f` and
`f/`; a page's, walk's or subtree's every key under its prefix), and the names on the way to them, lie wholly in
refreshed ranges is proven by those complete reads: a missing name there is absent, a missing directory
`ErrNotFound`, and a walk or summary target complete. Its evidence narrows its scope to that key or prefix with
`Unlocated` 0 only when the ranges hold every key that begins with it, since a scope is a prefix: a lookup of `f`
proven by its names keeps the listing's scope and count (`f.txt` begins with `f`). A question reaching any other key
keeps the listing's scope and count. The listing's own gaps stay
unlocated unless its coverage records each place (`Coverage.Unread`, `Located`): then its places leave out the keys
no refreshed range holds, as a range's do, and the rest is proven. A summary target is `Complete` only when its question is proven and its
key's state is known. A dataset made from a store's report (`Metadata.Origin`) has no `Unlocated`, as the report can
lag: outside refreshed ranges it proves no key absent and no walk or summary target complete, even one that holds
only present objects. A partial refreshed range (`RefreshedRange.Unread`, or `UnreadTruncated` for places counted
alone) proves nothing at or under a place it records, for its own keys: a lookup there is unknown with the place's
class as its reason, a walk hands the places that bear on its prefix on as `Unread`, and `Inventory.Gaps(key,
subtree)` lists them, and says whether the question also reads keys whose unread entries are a count alone. A program that takes a refreshed range from elsewhere, as `refresh.ApplyPatch` does, refuses one a manifest may not record with `RefreshedRange.Check`. The view checks every value it reads (a missing column, a negative size, a local kind swath
does not write), not every part's schema: an application admitting an inventory runs `Dataset.CheckSchema` first.
A call that fails returns an error of one of the contract's classes with its cause wrapped: data the reader refuses
is `ErrInvalidPage`, a refused access `ErrAuth`, and any other failure to read the dataset, a missing file of it
included, `ErrUnavailable`. A context's error is returned as it is and matches no class; an error returned by a
walk's own callback is returned as it is, so it need not match one.
[view/example_test.go](view/example_test.go) pages, looks up, summarizes and scans the photos dataset.

## The du tally

The package [`github.com/varveio/swath/reader/du`](du/doc.go) sums a walk's entries per requested key prefix by
du's rules: space on disk with directories' own blocks, and a file with several hard links once within each
prefix that holds any of its names. It lists nothing and imports only `reader/listing` and the standard library:
a caller hands `Tally.Add` each batch of a Walk, live or from an inventory, in any order, and reads
`Tally.Result` at any time. Its API is experimental: it may change in any release. `swath du` itself does not
use it: the command keeps its own tally, which sums every depth of one walk and counts a hard-linked file once
per run, under its smallest name.

Each prefix (`""` or a key ending in `/`) is summed as if it were the only one requested, and an entry counts in
every prefix its key begins with, its own entry included. A local file, symbolic link or other entry counts only
with its `AllocatedBytes` and its identity (`Links` 1, or above 1 with `Device` and `Inode`); without them it adds
1 to `AllocatedMissing` (checked first) or `Unidentified` and to no other figure except `Symlinks`, which counts
every symbolic link's name. A directory adds its own blocks, an object its size and time and no space on disk;
common prefixes, hard links (`KindHardlink`) and entries of unknown kind are ignored. The missing counters and `Unidentified` count names: each
name of a hard-linked file without a size or a time adds to `SizeMissing` or `NewestMissing`, though only one adds
the file's figures. `Add`
takes a whole slice or none of it: an entry of no kind or with a negative figure, a sum past int64
(`ErrOverflow`) or more hard-linked files than `Options.MaxInodes` (`ErrInodeLimit`) fails it, and every later
`Add` fails with the same error.

For every prefix, nested ones included, `Allocated` is a lower bound of `du -sB1` of the prefix on an acyclic
traversal scope, also after a walk stopped early; `Files` and `Size` never exceed their values over every entry
under the prefix, and `Newest` is never later than its value there. The missing counters are diagnostics, not
bounds. The walk covered a prefix when it returned no error, an inventory's walk reported
`WalkSummary.Complete`, and no `Unread` holds the prefix or lies under it (an `Unread` elsewhere leaves it
covered). Where the walk covered a prefix and its allocation evidence is complete (`AllocatedMissing` and
`Unidentified` are 0), `Allocated` equals what `du -sB1` reports for that directory, with three differences:

- A directory on another device is listed and not entered: its own blocks count and its contents do not. GNU
  `du -s` enters such a directory, and `du -sx` leaves out the mount point's own blocks.
- The prefix's own directory entry counts only when it is fed. A live walk of a non-empty prefix hands it on; a
  walk of the root does not, so a caller feeds the root's entry, a `KindDir` at key `""`, itself. An inventory
  has no row for its source root, so a root summed from one leaves out the root's own blocks.
- A same-device bind mount of an ancestor is a cycle: swath's walk enters it as an ordinary directory and counts
  it again, while GNU du detects the cycle and skips it, so on such a tree `Allocated` can exceed du's figure.

Every equality and bound against du holds on acyclic traversal scopes only, and on a tree that does not change
during the walk.

## The du view

The package [`github.com/varveio/swath/reader/du/tree`](du/tree/doc.go) draws the view `swath du` shows on a
terminal ([the view](../docs/totals.md#the-view)): the largest prefixes and objects at any depth, largest first,
each under its parent, the rest of each parent's children folded into a `(N more)` row. `swath du` draws its view
with it. Its API is experimental: it may change in any release. It imports only the standard library and
`golang.org/x/text`'s width tables.

`Select` chooses the rows from a `Tree`: the total and the nodes under it, each a prefix's or an object's
`Bytes`, `Objects`, `Missing`, `Children` and `Newest`, from whatever the program counted (a `du.Totals` maps onto
a `Node` field by field; the package documentation says how). The totals must add up: `du` counts a hard-linked file
once within each prefix, so a file with names under two sibling prefixes is attributed to one name before it is
summed. `Render` writes them to a writer for a `Layout`: the
total's label, the width, color on or off, the zone of the dates and the headings of the size and count columns.
A program adds columns of its own: each `Column` is a heading, an alignment and one formatted cell per row, a fold
row's included (its aggregate, or empty). As the width shrinks, `Render` drops the bar, then the share, then the
date, then the program's columns from the last to the first; the size, the count and the path stay, a path cut
in the middle. `Cells`, `Clip`, `Size`, `Count` and `Grouped` are the view's measures and number forms, for a
program's own cells to match it.
