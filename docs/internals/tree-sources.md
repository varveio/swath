# Tree sources (`internal/source/tree`)

The tree core shares ordered child splicing between local filesystems, Azure hierarchical namespaces
(HNS), S3's folder walk, Vercel Blob and HDFS. Azure uses `Walker` and its seekable-directory reader, `Ordered`. S3's
`--s3-listing tree`, Vercel Blob and HDFS use `Walker` and the token-only reader, `Delimited`. localfs uses `EmitRows` with its
own ranges, retaining descriptor ownership, unread-entry reporting, platform readers and count paths.

## Ordering and ownership

A reader must supply rows and child subtrees in unsigned byte order. A file is keyed `prefix + name`, a
directory `prefix + name + "/"`. The directory row followed by its subtree forms one contiguous interval:
`a-b < a.b < a/ < a/x < a0`. This requires each subtree's keys to extend its raw byte prefix. The core does
not establish that property for a provider whose routing uses normalized or otherwise transformed names.
Azure validates directory names before creating children, and the ordered output stage checks increasing
keys. Those checks detect malformed output, but cannot prove that a provider omitted nothing.

`Reader.Read` receives a `Range` describing a directory or one of its segments, and writes to `Out`:

- `Rows` emits rows and splices child work at its ordered position.
- `Seg` emits a continuation or chunk of the same directory at its ordered position.
- `Leaf` emits one row, regardless of a trailing slash in its key.
- `Descend` emits a directory row followed by its child; `NoDirs` suppresses the row only.
- `Prune` emits the directory row without walking it; `Omit` emits neither.
- `Folder` descends into a virtual folder: a child with no row of its own (an object store's common
  prefix). Its key extends the range's by one segment without `/`, possibly empty (`a//` below `a/`), and a
  `/`; anything else is a protocol violation and nothing is emitted. No path cleaning applies.

Rows transfer ownership to the emitter. A child transfers ownership even when `Child` returns an error.
`EmitRows` constructs a child only after the preceding rows were accepted: localfs retains a descriptor
at that point, so rejection of the rows cannot leak the child's reference. localfs keeps its own disposal
and unread callbacks; the generic walker disposes queued resource-bearing segments through its reader.

Children become available for work when an expansion returns. A cursor reader should emit one page and
its continuation segment, then return, rather than drain the directory before publishing child work.
This bounds that reader's page buffer; it does not itself bound pending work or ordered-output buffering.
The order stage's own admission and memory policies still apply. `Out` belongs to one goroutine.
A reader owns a segment once `Read` is entered and releases it on every return; the walker disposes it
only when it never enters `Read`. Directory handles in `Dir` must not own resources.

## Recursive exclusions and markers

The walker's recursive-exclude predicate proves that every descendant is excluded. It can suppress a
`Descend` child while the directory row still goes through ordinary filtering. Reader-owned `Prune` and
`Omit` take precedence. A virtual folder (`Folder`) keeps traversal apart from emitted rows: it can contain
a real marker object whose key equals its prefix, and excluding descendants does not exclude that marker,
so the predicate never applies to it and a virtual folder is always walked. A provider would have to prove
exclusion of both before omitting such a branch; `Delimited` does not try, and S3's folder walk installs
no predicate (ordinary filters still apply to the rows). A real marker returned inside its own prefix is a
`Leaf`, emitted once. `Delimited` rejects self-referential folder responses.

## Azure ordered directories

`Ordered` adapts a seekable directory listing in byte order of names into byte order of keys. Azure's
UTF-16 name order is adapted by its existing byte-order adapter first. A directory name `part` becomes
`part/`, so it must be held behind names such as `part-001`. Held directory entries are emitted when their
key belongs next.

A directory fitting in its first page is emitted whole. A larger directory emits its first page and a
remaining interval through `keyrange.Engine.Within`. That interval is local to the directory, not a
namespace-wide recovery fence. Splits can start between a directory's name and its slash-suffixed key;
`Lookup` resolves candidate directories behind the name seek that still belong ahead of the key cursor.
The cache keeps up to eight directory records, each with up to 1,024 entries of evidence. Active
readers fall back to lookups when their record is evicted.

The reader retains held rows and continuation state while retrying a later name page. Restarting the whole
logical page would replay already-consumed adapter tokens. First-page and resolution requeues use the
provider's requeue classification and cancellable backoff. The tree counters report first pages, whole
and split directories, held directories, candidate lookups, retries, and evidence resets and evictions;
range-engine counters describe segment work. Azure reports requests for the whole walk and shares HTTP
activity with the watchdog.

Neither the generic walker, Azure HNS nor the token-only folder walks declares durable coverage fences. Of
the tree sources the S3 folder walk, Vercel Blob and HDFS resume ([Resume](#resume-of-a-delimited-walk)); Azure HNS
keeps no journal. Unordered-directory spill is not implemented here.

## Token-only delimited folders

`Delimited` reads a store that lists one folder at a time with delimiter `/` and continuation tokens only, and
whose pages need not be in byte order (Cloudflare R2; [S3](../sources/s3-endpoints.md#cloudflare-r2)). A provider
supplies a `FolderLister`: one delimited list call from a prefix and a token ("" for the folder's first page)
to the objects directly in the folder, as rows of its own payload, its child prefixes as the service spelled
them, and the next token. S3's is `ListObjectsV2` with `Delimiter: "/"`, never `StartAfter` but
for one case: Backblaze B2 refuses its own token after a key of 1,024 bytes, and lists in byte order, so a start-after
is safe there (`b2List`). Its objects are mapped by the range listing's `rows`. Vercel uses folded list responses and maps `pathname` to the
key and `uploadedAt` to `last_modified`, the current blob's reported upload time.

A range is a folder (`FolderRange`). `Read` lists it whole, follows tokens only, and checks every page before
anything is emitted; a violation stops the run (`protocol`) rather than drop a row:

- every object key and child prefix starts with the folder's raw prefix bytes: a store that matched the
  prefix in another form (R2 matches NFC) returns keys that do not;
- an object key is not empty and holds no `/` after the prefix: with delimiter `/` every key that does is
  rolled into a child prefix, and the folder's own marker (its key the prefix) has an empty remainder;
- a child prefix is the folder's prefix, one segment without `/` (possibly empty) and one `/`, and is not the
  folder itself;
- no entry is listed twice in a folder;
- a truncated page carries a token the folder has not returned before; a terminal page needs none.

The folder's entries are then sorted by raw bytes, a child by its prefix (which ends in `/`, so it sorts where
its subtree belongs), and handed on: runs of objects as `Leaf` rows, each child as a `Folder`, listed by its
prefix exactly as returned, never normalized. That is the localfs argument: no sibling sorts between a
folder's key and the keys that extend it, so emitting each folder's sorted entries with its children spliced
in place is global byte order, whatever order the service sent. It relies on what the service's own
definition of a complete listing gives (continuation tokens and the delimiter's grouping), not on its order
or a seek (but for that restart on Backblaze B2, whose order is by bytes). The checks cannot see what a service never sends: a common prefix whose hidden members belong
elsewhere is caught only when they arrive, under the folder that does not hold them.

**Directories with rows.** A filesystem's child directories come in `FolderPage.Dirs`, as rows keyed as a child prefix is.
They pass the same checks, are charged as rows, and are emitted as `Descend`: the row, then the subtree
(`TestDelimitedDirs`). A resume does not emit the row of a directory on the path to its key again.

**Folders left out.** By default a folder that cannot be listed stops the walk. A provider's `Skip` can leave it out whole,
the entries of its earlier pages included, and say why it was unread, which goes to the run through
`source.Unreader`; nil says it is gone. The counts of folders completed leave it out, so the provider accounts for it in
its coverage (`TestDelimitedSkip`). HDFS does.

**The scope.** `Select` is a raw-byte prefix. The walk starts at its deepest folder (`Select` up to its last
`/`) and keeps from that folder, after validation, only the objects and child prefixes whose keys start with
`Select` (counted as `tree.out_of_scope` otherwise); below a kept child every key does. Validation, the
duplicate check included, covers every returned entry before the scope is applied. Leaving a child prefix out
is not safe by its spelling alone on a store that groups names in Unicode NFC: R2 merges `e\u0301/` and
`\u00e9/` into one common prefix spelled as one of them, so `\u00e9/` can hold `e\u0301/x`, a key of the scope
`e`. A child `F` outside the scope is left out without a request unless the NFD form of its segment begins
with the stem of the scope's remainder `r` (`Select` after the start folder's prefix): `NFD(r)` up to and
including its last starter (canonical combining class 0), or "" when `r` has none. Then `F` could hold keys of
the scope, and the run stops (`protocol`, `tree.violations.scope_alias`) before any request to `F`, naming `F`
and the scope; the user lists a prefix that ends in `/` instead (the folder above, or each folder wanted),
which has no such sibling. Why the rule is enough: a key `m` of the scope placed under `F` has a segment `s`
that starts with `r` and is canonically equivalent to `F`'s (`NFC(s) == NFC(seg F)`, so
`NFD(s) == NFD(seg F)`); `NFD(s)` is the canonical reordering of `NFD(r) + NFD(rest)`, and reordering only
permutes runs of non-starters, so the stem is a prefix of `NFD(s)`, hence of `NFD(seg F)`. So scope `a` is never
stopped by `\u00e9/` (`e\u0301`), scope `e` is, scope `\u00e9` is stopped by `\u1eb9\u0301/` (NFD e, dot
below, acute: where `\u00e9\u0323` belongs), scope `K` by `\u212a/` (NFD `K`), and a remainder of combining
marks alone by every folder outside it. The refusal is conservative: `F` may hold no key of the scope at all.
The argument needs two things this reader has: every folder prefix ends in `/`, and NFC and NFD are
segmentable at `/` (no canonical decomposition holds `/`, and `/` composes and reorders with nothing). With
them a scope that does not end in `/` (`logs`, covering `logs/` and `logs-old/`) and an `--include` narrowing
are exact in raw bytes, or the run stops.

A provider whose service matches and folds prefixes without normalization sets
`ExactPrefixes`. Vercel and HDFS use this contract, and so does the S3 folder walk on Amazon S3 alone (no endpoint, or
an `amazonaws.com` one, the store taken as S3; `byteExact`), whose documentation states UTF-8 byte order for keys
and prefixes. An S3-compatible endpoint that is not known to compare by bytes stays conservative, as does R2
given `--s3-compat s3` and a supplied client that names no route: being not R2 is not being byte-exact. Partial scopes apply the same raw-byte
filter without the normalized-sibling refusal, counted by `tree.scope_exact_prefixes`.
`tree.scope_exact_aliases` counts skipped folders whose normalized spelling could
overlap the scope, showing when that provider contract decided the result.
Raw-prefix, direct-child, duplicate and cursor validation still apply to every page.
The default remains conservative for stores such as R2 whose folding can merge spellings.

**Memory.** A folder is held whole while it is read. Each page is charged what its strings retain
(`FolderPage.Retained`: S3's decoded page keeps one arena at its URL-encoded size, so a key of decomposed
characters costs three times its length) or, where the provider says nothing, their lengths and its
payload's (`Bytes`); twice each entry's staging slot (the slot and the row it becomes); and each token in the
history its length and a map slot (the history keeps a copy, not the page's arena). One folder may stage
`FolderBytes` (64 MiB by default) and every folder being read at once `StagingBytes` (256 MiB). A page that
would pass either stops the run with `FolderLimitError` (cause `folder_limit`), naming the folder; staging
never waits, and is released on every return, cancellation included. Once a folder is handed on its rows are
the order stage's, under its own budget. A folder is not spilled: one larger than the bound cannot be listed
this way.

Responses in flight are not separately bounded, as for the range engine: a walk has at most one page in
flight for each folder being read (the order stage's workers and its drainer, which lists a queued folder
itself: `--workers` + 1), each body capped by the client's limit (16 MiB, HDFS 64 MiB, `objhttp`'s guard) until it is
decoded and charged. Vercel and HDFS default to four workers; an explicit worker count can raise it.
Decoder buffers and temporary strings are additional memory, not bounded by the staging allowance.

**Coverage.** A walk's report claims its scope only when every folder it handed out was read whole (the start
folder and each child spliced in); a walk that stopped says it is not complete.

**Progress and counters.** `Frontier` counts pages that held an entry or ended a folder, and empty continuing
pages within `keyrange.EmptyChainLive` of each other, for the watchdog. A page whose failure the provider's
`Requeue` accepts is asked again with the same token after `keyrange.RequeueBackoff`. `DelimitedCounters` are
the reader's counters (folders started and completed, pages, empty pages, requeues, objects, prefixes, markers,
empty segments, non-NFC names, out-of-scope entries, the largest folder's entries and bytes, peak staging,
the bounds, budget refusals, sort time and each kind of violation), placed in the provider's table
([Counters](counters.md#the-s3-folder-walk---s3-listing-tree)).

### The view of a delimited walk

A source listed through `Delimited` embeds a `*tree.DelimitedView` in the view it opens, as a range-engine source
embeds `keyrange.Registered`. `NewDelimitedView` builds the reader and its walker and binds them to the row schema.
The view supplies `Bound`, `Listed` (rows, a directory's included), `Frontier`, `Restart` and `Ended`, by which the
command says, before a resume whose last part is saved (`registry.Env.Empty`), that the scope was finished: the
attempt lists nothing and its own coverage is complete. `Coverage` is the report's coverage block: the scope's end is
reached when the folders completed, unreadable and vanished are the start folder and every child handed out and not
pruned, and the listing is complete when none of them was unreadable. The provider keeps what is its own: request
activity (`objhttp.Activity`), `Locator`, `Identity`, `Capabilities` and `Report`.

### Resume of a delimited walk

`Delimited.Restart(K)` makes a walk emit only the keys that sort after `K`, a key of the scope that an earlier
walk emitted: `source.Resumable`'s contract, where `K` is the journal's last published key
([the range engine's resume](range-engine.md#resume)). A key outside `Select` is refused. The journal keeps
committed output only, so the walk starts at its root as a first run does and filters each folder after it was
read whole, checked, scoped and sorted:

- an object is kept when its key sorts after `K`;
- the child folder whose prefix `K` starts with holds `K` (which may be its marker) and is kept: its own read
  drops its entries up to `K`;
- any other child folder `F` at or before `K` is wholly before `K`, and is dropped without a request: `F` is
  not a prefix of `K`, so the two differ at a byte within `F` where `F`'s is the smaller, and every key below
  `F` shares that byte (list checks at every level that a folder's keys start with its raw bytes). That
  holds only when the store groups under `F` no key of other bytes, which a store that matches names by a
  normalized form (R2) can do: a key added between the run and its resume under another spelling of a folder
  after `K` can make the store name that folder by a spelling before `K`. So `F` is dropped unread only when its
  name is spelled once, or the store matches by raw bytes (`ExactPrefixes`). A name is spelled once
  (`tree.SpelledOnce`) when it is valid UTF-8 and every rune is its own decomposition, a starter, and begins
  no other rune's all-starter decomposition: no other bytes then have its NFD form. Being both NFC and NFD is
  not enough: `K` is the Kelvin sign's decomposition, `;` the Greek question mark's, and a Hangul consonant
  composes with a vowel. The runes that begin such a decomposition are read from the build's Unicode tables
  (in ASCII, only `K`, `;` and `` ` ``), so the test is as current as those tables; it is conservative (a Hangul
  consonant alone is spelled once, but is treated as not). A folder not spelled once is read to be checked
  (`tree.resume_checked_folders`), and so is every folder below it, whatever its name: a key that does not
  start with its folder's bytes, at any level, stops the run (`protocol`) as on a first walk, and nothing of a
  subtree that passes is emitted;
- a child folder after `K` is wholly after it by the same argument, and is walked as on a first run.

Only a folder whose prefix `K` starts with can hold an entry at or before `K`, so the folders read again are
the ones on `K`'s path, one for each `/` of `K` below the walk's root, and the root, and the subtrees before
`K` read to be checked: none in a bucket whose folder names before `K` are spelled once. Their cost is the
resume's overhead (`tree.resume_folders_reread`, `tree.resume_checked_folders`); `tree.resume_skipped_folders` counts the subtrees left out
unlisted and `tree.resume_skipped_objects` the objects listed again and dropped. No listing starts at a key: a
resumed walk sends continuation tokens only (B2's exception above aside), and relies on the store's order no more than a first run. Every
validation applies to a folder read again, an entry at or before `K` included, and so do the staging bounds:
`K`'s ancestors are held whole, as they were.

Every `Delimited` walk can restart: `s3.OpenedTree`, `vercel.Opened` and `hdfs.Opened` take `Restart` and `Ended`
from their [view](#the-view-of-a-delimited-walk) and declare `Capabilities.Resume`, S3 only for its own client or a
supplied one with a route. Vercel and HDFS match prefixes by their
raw bytes (`ExactPrefixes`), so their resume reads no folder wholly before `K` to check it.

A directory with a row of its own (`FolderPage.Dirs`) sorts before what is below it, so where it holds `K` an earlier
walk emitted its row: the resumed walk descends without it (`Out.Reenter`), unless the filters exclude all of it. A
folder before `K` that could not be read (`Skip`) is not visited again: the journal has it
([durability](durability.md#places-that-could-not-be-read)).

The resumed walk emits what a first walk would emit after `K` provided each folder still answers as it did.
A bucket that changed is listed as it is now, as on the range engine: a key added before `K` is not in the
dataset, one added after it is, and a key that was there throughout and sorts after `K` is either listed or
the run stops (`protocol`). On R2 a key added with the NFC name of an existing key replaces that key, as R2
does; that is a change to the key, not a loss.

What it does not have: durable spill (no coverage fences, so a resume lists every key after `K` again, also
those an interrupted run had spilled), and a resume for the other readers. `Ordered` (Azure HNS) cuts
directories into segments at seeks and would restart differently. Tests: `TestDelimitedRestart`,
`TestDelimitedRestartRequests`, `TestDelimitedRestartValidates`, `TestDelimitedDirsRestart` (`source/tree`), `TestTreeRestartOnR2`
(`source/s3`), `TestRestart`, `TestEnded` (`source/vercel`), `TestRestart` (`source/hdfs`), `TestTreeDatasetResumes`,
`TestTreeResumeFollowsJournal`, `TestVercelDatasetResumes`, `TestHDFSDatasetResumes` (`cli`),
`TestTreeRunInterruptedResumes`, `TestVercelRunInterruptedResumes`, `TestHDFSResume` (`command`). The crash matrices of `inventory` and `command`
([testing](testing.md)) do not run the folder walk.

## Other directory APIs

A token-only ordered API can reuse the walker and continuation segments without `Ordered` or
`keyrange.Engine`.
A streaming reader would have to preserve real markers and validate byte order across pages.
Vercel instead uses `Delimited` to sort complete folders, so its walk does not depend on native order.
One large flat folder remains a serial cursor chain; tiny folders can amplify requests.

Cloudflare R2's observed listing order differs from raw key order even within a directory, and normalization
can change routing and subtree placement, so its pages cannot feed `Ordered`. `Delimited` sorts each whole
folder instead (sorting each page is insufficient), and validates placement by raw bytes. A global external
sort, a spilled folder, key-range parallelism within one folder and a model of R2's comparator are not
implemented: the measured comparator is not a service contract, and checking page order alone cannot prove
that a seek or range bound omitted nothing.
