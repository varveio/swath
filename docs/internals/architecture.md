# Architecture

Swath lists a source (a local directory tree, an S3 or GCS bucket, or an Azure Blob container) and writes a
globally key-sorted Parquet dataset ([../dataset.md](../dataset.md)). It is one pure-Go (`CGO_ENABLED=0`) static binary.
What it promises, and the invariants I1–I12 that keep it true, are in [contracts.md](contracts.md).

## Pipeline

```text
provider ──ranges──▶ order ──ascending row segments──▶ parquet router ──parts──▶ encoders ──▶ dataset publish
(source providers)     (bounded reorder)                 (boundaries, ordinals)   (one goroutine per part)
                                                    └───▶ text sink (formatters ──▶ one ordered stream, one file or stdout)
```

Order comes from the ranges, not from a sort afterwards. A provider expands a *range* into rows that are
already ascending and into child ranges that sort between them. The order stage walks that tree depth-first,
which is global key order, and streams rows at the frontier with bounded memory. The router cuts part
boundaries by size (deterministic for a given listing) and, with `--part-interval` (30 s by default), by age (timing-dependent);
per-part encoders write them in parallel; the dataset package publishes them in order. There is no external
sort: no sorted runs staged on disk and no merge pass. What does sit on disk before publication is ordinary
pipeline state: closed Parquet parts in `.swath/parts/` (claimed while their journal record is written,
then renamed into `data/`) and, with spill, rows ahead of the frontier, read back in key order.

A count (`swath du`, `swath diag count`) has no sink that needs order, so `order.Count` takes the place of the order stage
and everything after it: workers expand the same ranges and the rows are counted and dropped as they arrive,
with no reorder buffer, no spill and no file ([ordering.md](ordering.md#counting-without-order)). Text rows in no
order (`--no-sort`) take the same path into the text sink instead of dropping the rows: each worker formats its
own batch and writes its lines whole ([ordering.md](ordering.md#counting-without-order)).

**The split decision** (range engine, after each full page of a range): the owner places a pivot outside the
engine's mutex (the further of the anchor reflection and the galloped density step, never a sliver), then,
under the mutex, splits only if workers are idle (demand), the range ranks among the largest remainders, a
structure boundary or the pivot passes the guards and, for a bounded range, the admission gates estimate
that the remainder and both children are worth their requests. It then emits `(cursor, pivot]` and
`(pivot, hi]` and returns, and the children become claimable
([range-engine.md](range-engine.md)).

## Packages

| Package | Role | Imports |
|---|---|---|
| `cmd/swath` | the `swath` binary: `command.Exit(command.Main(...))` with the process's arguments and standard streams | command |
| `internal/command` | the command line as a function, internal to Swath: `Main` runs one command line and returns its exit code, `Exit` exits with it as the binary does, and `Main`'s host argument names the program a copy is built into, which `--version` then states. The commands (`list`, `du`, `resume`, `show`, `import`, `diag list`, `diag count`; `du --from-dataset` reads a committed dataset through `reader` and `registry.DatasetTotals` instead of running a listing; `import KIND` takes the kind's help, flags and run from its `importer.Kind` (`internal/importer/s3inventory`, `internal/importer/s3metadata`, `internal/importer/gcsinsights`, `internal/importer/gcsinventory`), listed in `importKinds`: its flag set holds the shared flags and that kind's only, so no store's scheme or flag is named here, and SOURCE is handed to the kind as given); flags into `inventory.Config`'s three groups (`Source`, `Output`, `Limits`, validated once by `Run`: a `*inventory.ConfigError` for a bad value or combination), with each provider's own flag group; usage generated from the flag set. Terminal detection (`--format auto`, color, the live progress line) follows the stdout and stderr given to `Main`: a writer that is not an `*os.File` is not a terminal. Process-wide policy is set when `Main` is called, never when the package is imported, for a process dedicated to the call (the binary, or a host's child): the Azure SDK's own log turned off, SIGPIPE ignored, `signal.Notify` on a channel, the run canceled through `context.WithCancelCause` with the signal as cause (so SIGINT is class `interrupted`, 130, SIGTERM `terminated`, 143, and SIGHUP `terminated`, 129, unless ignored at start (`nohup`); on Unix `Exit` then kills the process by the signal it got), and a forced exit after the shutdown grace, the one path on which `Main` ends the process instead of returning. `List` (`embed.go`) is `swath list` for the public `command.List`: it hands `runWith` the arguments `command` builds from `ListOptions`, sets none of that policy, offers a progress callback the snapshots `supervise` takes for the progress file, and returns the outcome `conclude` exits with plus a reason (`output_in_use`, `source_not_found`, `source_denied`) read from the run's error and its provider's cause | listing, registry, cli, journal, dataset, importer, importer/s3inventory, importer/s3metadata, importer/gcsinsights; no provider (`cli` registers them) |
| `internal/inventory` | `Run(ctx, Config) (Report, error)`: opens the source by its root's scheme, wires it to order, router, dataset; the run report | source and all below, no provider |
| `internal/importer` | what converting a store's inventory report into a dataset needs whatever the store: the `importer.Kind` each `swath import KIND` is (its name, which is also the origin kind it records, summary, the URL schemes its SOURCE takes for completion, help with the group of its own flags, `Origin`, which words the origin it records for `swath show`, `Define`, run, which checks SOURCE itself and refuses a command line with a `UsageError`) and the flags all kinds share (`Common`, `DefineCommon`, which each kind's options embed whole, and `Common.Complete` fills in); the `--report` JSON with the kind first (`Envelope`); publication (`Publish`: a `Produce` function's parts and `dataset.Meta` encoded into an `Output` and published into a local directory or a bucket, as a listing publishes, with `cuts.txt`; `Destination`, whose `Preflight` makes its refusals before a kind opens its source), and what every kind's manifest and report say of it (`Meta`, `Result`); the copies of a report's files from a bucket (`Fetcher`: `Fetch` for a group of files while the stream path reads it, `Stage` for all of them); the `duckdb` command line runner (`Duck`: SQL on stdin, a process group per run; `Sample`, `Partition` (by key range), `SortTo`, `Transcode`, all on the key's bytes, `KeyBytes`; `Require` loads the extensions a kind reads with, `Setup` and `Env` are what its sessions run and hold before a query, left out of the ones that only sort spooled files), `SeedSplitters` from a prior dataset's cuts, and the errors and report fields importers share (`ErrMalformed`, `OrderError`, `FallbackError`, `Timings`) | source, jsontime, cli, dataset, inventory, journal, parquetout, registry, filter |
| `internal/importer/sorted` | what puts an import's rows in key order and into parts, generic over the kind's row payload: `Encoder` (a sorted input encoded into a `Run` through a router of its own, its parts local or uploaded as they are encoded, its rows checked and reduced by the kind's `Order`), `Place` (the runs end to end as the dataset's parts, no key in two), and `Encoder.Convert`, which picks between the two ways rows are put in order and says which it took (`Conversion`). The stream path reads a kind's `Files` as they are: those that overlap by their key statistics (`Files.ReadFooters`) are merged before encoding, each read ahead on its own goroutine; the others are encoded at once. A run the kind's `Order` finds out of order has its files read again and sorted in memory, and files whose runs overlap after all are read again, merged. At most `maxMerge` files are merged or open, about what `duckdb` is given in memory, and `repairRows` rows sorted; more is an `importer.FallbackError`, and sorted by range. The range path is `Encoder.ByRange`: the kind's `Source` (a SELECT, how a key's rows are sorted, a reader of the sorted files, a seed, and what no two of a key's rows may share) sampled or seeded for splitters, routed and sorted by `duckdb` a key range at a time, each encoded as it lands, the rows routed, sorted and read back held equal (`RangeStats`); `OpenParquet` reads a Parquet file, a report's own or one `duckdb` sorted, by the kind's columns (`Int64s` checks their types and reads their times); `DefineMode`, `DefineSeedFrom` and `DefineDuckDB` are the flags of all this, of which a kind takes those it has a use for. Key order is always the key's bytes | importer, cli, objfile, inventory, dataset, parquetout, schema, registry, source, faults |
| `internal/importer/s3inventory` | `swath import s3-inventory`: an S3 Inventory report (its `manifest.json` and CSV, Parquet or ORC files, local or copied from `s3://`) into a `swath/s3-objects/v1` or `swath/s3-versions/v1` dataset with the inventory's own fields as extra columns; its files as `sorted.Files` (ORC through `duckdb`) and as the SQL of a `sorted.Source`, put in order by `sorted.Encoder.Convert`, published by `importer.Publish`; its `Kind`: the flags only it takes and its help ([swath import s3-inventory](../commands/swath-import-s3-inventory.md)) | importer, importer/sorted, dataset, schema, cli, objfile, reader |
| `internal/importer/s3metadata` | `swath import s3-metadata`: an AWS S3 Metadata live inventory table (Iceberg, a row per version and delete marker in no order), looked up from `s3://BUCKET` (`openLive`) or a local copy of its directory (`openLocal`), into a `swath/s3-objects/v1` or `swath/s3-versions/v1` dataset with the table's own fields as extra columns. The snapshot is resolved once, on the table's `main` branch, and every read is pinned to it (`table.pin`); the rows are sorted by the range path, a key's by `sequence_number`, most recent first, and which is current is decided as they stream (`reducer`), before a delete marker is left out; every row read is accounted for (`Counts`); its `Kind` ([swath import s3-metadata](../commands/swath-import-s3-metadata.md)) | importer, importer/sorted, source/s3 (its credentials), dataset, schema, registry, source, jsontime, cli, reader |
| `internal/importer/gcsinsights` | `swath import gcs-insights`: one bucket's rows of a GCS Storage Insights dataset (a view in BigQuery) into a `swath/gcs-objects/v1` or `swath/gcs-generations/v1` dataset, its rows those of `gcsobject`. A first query (`survey`) finds the bucket's one snapshot and counts its rows by kind; a second, pinned to that snapshot, selects the rows in key order; both finish before `importer.Publish` makes the output, so what BigQuery refuses leaves none. The rows are read by offset, `readAhead` pages at once, and stream in order into one `sorted.Encoder` run, order checked and never repaired (`gcsobject.Checked`), as many rows as were counted. With `--staging` the second query is an `EXPORT DATA` to a directory of a bucket (`staging`), its files read by `gcsobject.Reader` as an inventory report's are; one that fails or is interrupted is stopped and waited for before its files are deleted; if its end is not confirmed, they are deleted all the same and the prefix reported. `bq` is the client: the five calls of the BigQuery REST API it needs (`wire.go`: jobs.query, insert, getQueryResults, get, cancel) over `net/http`, with the GCS client's credentials (`gcs/client.Tokens`) and `objhttp`'s retries and `Guard`; every query names its columns, takes values as parameters only and carries what is left of `--max-bytes-billed`; each is accounted for in the report (`QueryReport`: polls, pages, bytes billed, cache). `bigquerytest` is the fake the tests query; its `Kind` ([swath import gcs-insights](../commands/swath-import-gcs-insights.md)) | importer, importer/sorted, importer/gcsobject, source/gcs (its credentials and client), source/objhttp, objfile/remote, dataset, schema, registry, textout, source, jsontime, cli, reader; the BigQuery API |
| `internal/importer/gcsinventory` | `swath import gcs-inventory`: a GCS inventory report (its manifest and Parquet shards, local or copied from `gs://` through `objfile/remote`) into a `swath/gcs-objects/v1` dataset, its rows those of `gcsobject`. The shards' footers must have as many rows as the manifest's `recordsProcessed`; `sorted.Encoder.Convert` merges the shards, or sorts them by range with `duckdb` past its limits, through `gcsobject.Reader` either way: a row with a `timeDeleted` is counted and left out. `inventorytest` makes the reports the tests read; its `Kind` ([swath import gcs-inventory](../commands/swath-import-gcs-inventory.md)) | importer, importer/sorted, importer/gcsobject, dataset, registry, jsontime, cli, objfile/remote, reader |
| `internal/importer/gcsobject` | an object as every GCS import has it: the row (`Object`), the fields it is read from by the names Google gives them (`Fields`), the schema (`NewSchema`: the GCS listing's own columns through `schema.Lift`, then the extra columns of the fields a source has) the check of its order (`Checked`), and Parquet files of them (`Reader`: converted by `sorted.Encoder.Convert`, each row checked and counted as it is read, one of another bucket refused, and the rows kept those written) | importer, importer/sorted, schema, source/gcs, reader |
| `internal/importer/importertest` | what tests of imports share: the `duckdb` they run (required when `SWATH_TEST_DUCKDB` names it) and fixtures kept as one archive; tests only | importer |
| `internal/cli` | the command line's flag table (`Flag`, `Define`, `Described`, the flag values) and help groups; the flag groups the providers share, `StoreGroup` (filling `source.Store`) and `EngineGroup` (filling `keyrange.Common`); each provider's registration, one file each (`s3.go`, `gcs.go`, `azblob.go`, `localfs.go`, `vercel.go`): its factory, registered from `init`, its flags and their environment variables and conflicts turned into the provider's options, and the source a run takes (the provider's opened view joined with `registry.From`) | registry, source, keyrange, objhttp, parquetout, pflag, every provider |
| `internal/source` | the provider contract: `Provider[R, P]`, `Emitter[R, P]`, `Disposer[R]`, `Erase`; what was not read (`Unreader`); the optional interfaces (`Identified`, `Resumable`, `Capable`, `Reporter`, `Traced` among them: see [providers.md](providers.md#registry-and-optional-interfaces)) | schema, runtrace |
| `internal/registry` | `Factory` by URL scheme, `Register`, `Lookup`; `Source`, an opened provider bound to the typed stages (`From`, `Bind[R, P]`, `Run`: a `bind.Bound` whose rows go where the run's `Env` sends them, the part router, a text stream or nowhere); `SchemaInfo`, the producers' schema declarations by id (`Factory.Schemas`), and `DatasetTotals`, the same totals and filters over a committed dataset's rows (`swath du --from-dataset`) | bind, source, schema, order, parquetout, textout, dataset, totals, reader, seekparquet |
| `internal/bind` | a provider bound to its row schema (`Provider[R, P]`) and listed into a sink its caller supplies: unordered (`Count`, `order.CountWithSink`) or through the order stage (`Run`); the column bindings of the filters, the object bytes, the versions counts and the per-prefix totals between provider and sink. It chooses no sink | source, schema, order, filter, totals |
| `internal/source/localfs` | filesystem provider: Linux `getdents64` engine, portable engine; its row payload `Entry` and schema `swath/local-entries/v1`; `Open`, its opened view, whose `Begin` readies a listing (pruning, a count's processors) | source, schema, bind, dataset, longpath, tree |
| `internal/source/keyrange` | the range engine: `(lo, hi]` ranges, seed, owner-side splits (demand, rank, admission gates), safe pivots, guards, structure probes, requeue, counters, group mode (a versions listing's repeated keys: groups.go), warm start and a counted prior's plan of tiles (prior.go, plan.go); behind a page fetch and a provider description; `Registered`, the optional interfaces an engine provider gives its registered source; the run trace's events ([trace.md](trace.md)) | source, schema, counters, faults, runtrace, buildinfo |
| `internal/source/keyrange/keyrangetest` | test fixtures: a fake listing API over sorted keys, the fixture and hostile keyspaces; imported by tests only | – |
| `internal/source/s3` | S3 provider on the range engine: the ListObjectsV2 page fetch, its row payload `Object` and schema `swath/s3-objects/v1`, for `s3://` roots. With `--all-versions` (`NewVersions`): the ListObjectVersions page fetch, its payload `Version` and schema `swath/s3-versions/v1` (grouped), its native page and continuation token; `Open` and `OpenVersions`, its opened view; `OpenLive`, a bucket's client for the library's live source, with no range engine | source, schema, bind, keyrange, s3/client, live |
| `internal/source/azblob` | Azure Blob provider on the range engine for flat namespaces and the tree core for hierarchical namespaces: namespace admission, the List Blobs page fetch through the byte-order adapter (one per `Expand`), its row payloads `Object` and `Version` and schemas `swath/azure-objects/v1` and `swath/azure-versions/v1` (grouped: `--all-versions`, `NewVersions`); `Open` and `OpenVersions`, its opened view; `OpenLive`, a container's client for the library's live source, with no admission and no range engine | source, schema, bind, keyrange, tree, azblob/client, azblob/order, live |
| `internal/source/tree` | ordered directory splicing shared with localfs; generic walker and seekable-directory adapter for Azure HNS ([tree sources](tree-sources.md)) | source, schema, keyrange |
| `internal/source/azblob/order` | the byte-order adapter: serves the range engine's queries in byte order over List Blobs' UTF-16 order (spans cut at names at U+E000 and above, lazy splits, page-atomic chains with their own tokens, its `order_*` counters) | source, keyrange, counters, azblob/client, utf16order |
| `internal/utf16order` | Azure's listing order (UTF-16 code units) on UTF-8 bytes: the comparator the Azure client, the byte-order adapter and the replay's Azure route share | – |
| `internal/source/gcs` | GCS provider on the range engine: the objects.list page fetch, its row payloads `Object` and `Generation` and schemas `swath/gcs-objects/v1` and `swath/gcs-generations/v1` (grouped: `--all-versions`, `NewGenerations`); `Open` and `OpenGenerations`, its opened view | source, schema, bind, keyrange, gcs/client |
| `internal/source/objhttp` | what all object-store clients share: the retry loop (backoff, exhaustion), failure classes and transport classification, credential errors, client `Meter`, token waits, Guard and capture, transport pool, `Activity` (a client's request activity, each part zero where a supplied client does not count it), route canonicalization; a failure's class in the listing contract (`ListingClass`); `objhttptest` holds the retry contract all three clients pass | source, counters, tokensource, reader/listing |
| `internal/source/s3/client` | ListObjectsV2 and ListObjectVersions, and HeadObject and HeadBucket for the live source's lookups: SigV4, credentials, S3's answers and their classes, the page parser | objhttp |
| `internal/source/gcs/client` | objects.list: OAuth2 credentials, a transport pool of one HTTP/2 transport per 16 workers, the JSON API's answers and their classes, JSON decode checks | objhttp |
| `internal/source/azblob/client` | List Blobs and account/namespace checks, and Get Blob Properties for the live source's lookups: credential and SAS handling, API-version and start bound policy, Azure status/code precedence, SDK decode checks | objhttp, utf16order |
| `internal/source/tokensource` | shared OAuth token cache and one refresh in flight, cancellable waits, the shell-command bearer token source | oauth2, singleflight |
| `internal/order` | bounded reorder of a range tree into one ascending stream, with the stream-wide order guard (`Run`): spill and durable spill, the frontier window that admits a planned run's tiles, the segment tail after listing; the unordered count of a dry run or of text rows in no order (`Count`) | source, schema, dataset |
| `internal/schema` | provider-neutral: `Row[P]` (a key and a typed payload), `Schema[P]` (columns as accessors of P, logical and heap size, spill `Codec[P]` and the optional contextual `DeltaCodec[P]`, `Container`: a row that is no object, a local directory, derived from `Info.Containers`), `Info` (with the [version roles](parquet-output.md#version-roles)); `Bind` takes a schema id's key settings, version roles and its columns' names, types and nullability from the reader module's spec; `BindVersions` derives the version roles' accessors | reader |
| `internal/textout` | the text sink: the schema's columns as TSV, JSONL or the table, to a file (gzip, zstd) or stdout, rows formatted by parallel formatters into one ordered stream ([ordering.md](ordering.md#the-waits)), or with `--no-sort` by the listing's workers, a batch's lines written whole as they come; `swath du`'s prefix rows (TSV, JSONL with `prefix_base64` for a name that is not UTF-8, or the readable table), and its view's headings over `reader/du/tree`, which draws it | schema, dataset, totals, reader/du/tree |
| `internal/filter` | the row filters (globs, regular expressions, sizes, times, storage classes) and the includes' prefix narrowing | schema, source, shellword |
| `internal/totals` | `swath du`: per-prefix sums (objects, directories, the size and the allocated bytes each with the objects missing it, newest time) below the source's prefix, from concurrent batches, capped at `--max-prefixes` (and `--max-inodes` for the hard-linked files a local tree counts once); the adaptive view (`ViewRun`, `View`: the 100 largest nodes of each depth, exact, from runs of rows, [ordering](ordering.md)), handed to `reader/du/tree` as a `Tree` (`View.Tree`) | reader/du/tree |
| `internal/parquetout` | schema binding, codec, part router (`Router[P]`), encoders over the seekparquet module's part writer | schema, dataset, buildinfo, seekparquet |
| `internal/dataset` | layout, overwrite safety, manifest, footer stamp names, publication gate and order, the part cut rule a sink states for the segment tail (`SegmentPlan`) | faults, longpath |
| `internal/journal` | the journal (CRC-framed records of committed parts, synchronous appends by the ordered committer), resume identity | dataset |
| `internal/counters` | the counter table (definitions + one atomic each); summaries and docs are generated from it | – |
| `internal/runtrace` | the run trace's writer (`swath diag list --trace`): events encoded by their caller, written by one goroutine through a bounded buffer, dropped and counted rather than waited for ([trace.md](trace.md)) | – |
| `internal/faults` | named crash points for the crash-matrix tests (one atomic load in production) | – |
| `internal/shellword` | a word quoted for this platform's shell (POSIX single quotes, or Windows double quotes), so that a command or a value printed for the user can be pasted as printed: the resume advice, `swath show`'s recorded command, a refused pattern | – |
| `internal/longpath` | `Stat` and `Open` of a path past PATH_MAX, resolved one name at a time when the kernel refuses it by its length (Linux, macOS): a local root that deep, and the output's checks against it | – |
| `internal/buildinfo` | the binary's identity (tool, version, VCS revision; the linker's `Version` and `Revision` first; in a host that embeds `command`, the version of the `swath` module the host depends on and no revision, since the toolchain's stamps are the host's): the report's `build`, `--version`, the resume identity's tool, the footer's `created_by`, the clients' User-Agent | – |

The list clients are built on the vendors' SDK service clients; what is the SDK's, what Swath keeps and why:
[clients.md](clients.md).

**The library** (experimental, [library.md](../library.md)). Package `github.com/varveio/swath/source` holds
`Source`, an opened live location that answers the listing contract's Page, Lookup and Walk (`reader/listing`) with the
checks and page tokens every object store's pages share; it links no provider and no cloud SDK. A provider's
public package, under it, opens one with typed options and no flags: `github.com/varveio/swath/source/s3` (`s3.Open`) over
`internal/source/s3.OpenLive`, whose one-level call is one delimiter ListObjectsV2 and whose lookup is HeadObject,
then HeadBucket after a 404; `github.com/varveio/swath/source/azblob` (`azblob.Open`) over
`internal/source/azblob.OpenLive`, whose one-level call is one delimiter List Blobs served in byte order
([its live source](providers/azblob.md#the-live-source)) and whose lookup is Get Blob Properties, then a one-entry
List Blobs after a 404; `github.com/varveio/swath/source/gcs` (`gcs.Open`) over `internal/source/gcs.OpenLive`, whose
one-level call is one delimiter objects.list and whose lookup is objects.get, then buckets.get after a 404 with reason
`notFound`; and `github.com/varveio/swath/source/local` (`local.Open`) over `internal/source/localfs.OpenLive`, a directory
the caller holds, whose one-level call reads one directory relative to it and whose lookup resolves a key one name
at a time. `internal/live` joins the two: the `Store` a provider implements, and the `Source` over one
(`live.NewSource`), which package `source` defines `source.Source` on, with methods that call it. A provider's failures take the
contract's classes through `objhttp.ListingClass`, which reads them as the command's `objhttp.Label` does. Neither
package links the command, pflag, the registry, the run pipeline or a writer (`TestLibraryImports`).
`github.com/varveio/swath/refresh` (`refresh.Prepare`) is the library package that writes: it runs the lister on
a prefix and writes its rows as the listing writer does. It names no provider. It asks the opened `Source`'s store
for `live.Lister`, which each store implements in its own package in a few lines over its ordinary opener
(`s3.Open`, `gcs.Open`, `azblob.Open`, `localfs.OpenDir`): the listing the command would open of the same prefix,
by the same choice of engine, with the options the saved listing's collected columns and metadata tier set
(`source.Collect`, the reverse of what each opener's report states). The opened listing comes back with its rows'
type erased (`bind.Listing`, `bind.Erase`): the provider and the order stage run on the provider's own rows, in
the store's package, so they spill as a listing's do, and the rows reach the sink as references
(`schema.Erased`). `refresh` runs it through `Prepared.Run` into `parquetout.NewRouter` over that erased schema,
whose parts it stages in the dataset directory, checks the provider's coverage report and the row counts, and
writes a later snapshot manifest with SeekParquet's `ReplaceSpans`. `Prepare` is two halves, which `ReadPatch` and `ApplyPatch` run on two machines: the read writes the parts (`readPatch`), and the second half names them in the manifest (`applyPatch`). `ApplyPatch` first copies a patch's parts into staging files and reads them in full through `stagedSource`, which serves them at their final names. Which key ranges a prefix replaces is
`refresh`'s own rule, by the saved listing's schema: a local tree's, in which directories have rows, or an
object store's. A listing of a tree from one of its directories holds no row for that directory, so it is a
`bind.Keyed`, whose lookup reads that row as the parent's listing writes it: a local directory's, and an Azure
hierarchical namespace's. No source package knows a refresh. So `refresh` links
the part writer, as the
command does, and only the providers the program links itself: with `source/local` alone, no cloud SDK
(`TestNoProviderLinked`). It writes the dataset directory through `internal/dataset`, beside the listing
writer's own publication: `dataset.Dir`, the directory opened once as an `os.Root`, and its `Sub`, a directory of it
opened as one of its own (not through a link), whose `Install` creates a file under a name it keeps (a hard link,
never a replacement, an existing file verified by its bytes) and syncs the directories with `SyncDirIn`, which
flushes them on Windows as the listing writer does. `refresh.Current`, `refresh.SetCurrent`, `refresh.ClearCurrent`
and `refresh.Prune` coordinate updates to the `CURRENT` snapshot pointer through `dataset.Dir.Lock` (`.swath/lock`),
`ReadCurrent`, `ReplaceCurrent`, `RemoveCurrent` and `CleanCurrentTemps`, and `swath show` and
`swath du --from-dataset` follow `CURRENT` through SeekParquet's `OpenDir` and `reader.OpenDir`. It runs on Linux,
macOS and Windows.

`Source.Walk` lists a prefix flat. A store (`live.Store`) builds a provider of its own for each call,
over its shared client (S3's, GCS's and Azure's `Live.Walk`: the range engine with no seed and no probes, Azure's
after the namespace admission of `New`), binds it to its schema
and runs the order stage's unordered count into the walk's sink (`live.Count`: `bind`,
`order.CountWithSink`, each range's keys checked ascending, and each run of a range's keys checked apart from every
other run's before the sink sees it, so no key reaches it twice). The count's workers hand that sink batches of
entries, which it checks and hands to the caller's function one at a time from the goroutine that called
`Walk`, each worker waiting until its batch is taken; the extents not read reach it through the count's
`order.UnreadSink`.

`order` and `parquetout` know nothing about sources; providers know nothing about Parquet. The pipeline packages
(listing, order, parquetout, dataset, schema, journal, registry) import nothing under `internal/source/`, and
`internal/source` and `internal/registry` import no provider: `internal/source` `TestImportBoundary` checks it,
transitively. The other way round, what providers are built from (`internal/source`, `keyrange`, `objhttp`,
`tokensource`) imports none of the command's composition (pflag, `registry`, `parquetout`, `textout`, `cli`),
transitively, nor does any provider, which `cli` registers; their parquet-go arrives only through
SeekParquet's reader (`schema` → `reader`): `cli` `TestProviderImportBoundary`.
`internal/order` and `internal/dataset` reach no cloud SDK module either (`internal/order` `TestNoCloudSDK`): a store's
failure is classed by its `HTTPStatusCode`, which `objfile`'s GCS and Azure writers attach to the errors they report
(`objfile.WithHTTPStatus`) and the AWS SDK's response errors carry, so `dataset.FailureClass` names no SDK error type.

**Importable packages.** Two package trees are importable on their own, and import nothing of the lister, so a
program that reads Swath datasets builds none of the lister's dependencies: `reader` (`github.com/varveio/swath/reader`: the schema ids and their
columns, the manifest's `extensions.swath`, typed rows decoded from SeekParquet rows, and a `Dataset` that opens a
dataset, hands on its metadata, checks its schema, and exposes the underlying SeekParquet dataset for reads; the SeekParquet module
and the standard library only; [../../reader/README.md](../../reader/README.md)), with four experimental packages:
`reader/du`, a du-style tally of listing entries per key prefix, `reader/du/tree`, the view `swath du` draws (its rows chosen and written, over the standard library and
`golang.org/x/text`'s width tables only), `reader/listing`, the contract of the questions (Page, Lookup, Walk, and an
inventory's Scan and Summarize) as types over the standard library only, and `reader/view`, which answers them from an opened dataset through SeekParquet and `objfile` (a dataset in an object
store opened as files read by byte range, pinned across opens and process restarts, by URI with default
credentials through `objfile/remote`, and its create-only write side; [../../objfile/README.md](../../objfile/README.md)). Both
are packages of the one module, `github.com/varveio/swath`, whose `go.mod` carries no `replace`, so the module
is importable as a library and one tag versions all of it
([RELEASING.md](../../RELEASING.md#versioning)). The lister imports `reader` because its producers' schemas
are bound to the reader's specs (`schema.Bind`), so what Swath writes and what a reader decodes are described
once. It imports `objfile` for a dataset written to a bucket: the uploads, the manifest's
conditional creation and the read-back of retained parts go through `objfile/gcs`, `objfile/s3` or `objfile/azblob` and `objfile/remote.OpenDestination`
([durability.md](durability.md#a-dataset-in-a-bucket)); `objfile/gcs` speaks GCS's JSON API directly over `net/http` with `cloud.google.com/go/auth/credentials`, linking no `cloud.google.com/go/storage` or gRPC packages. Neither imports the lister or the other: a program that imports `reader` links no cloud SDK (`TestNoCloudSDK`).
The optional objfile byte cache rejects an already cancelled read context before
lookup, for both scalar and batched reads ([cache contract](../../objfile/cache.go)).
The reader and SeekParquet adapter preserve the caller's cache policy in the
context. Callers of SeekParquet bulk scans and aggregations choose whether their
Source should cache those reads;
with objfile they can mark `objfile.CacheBypass` to avoid byte-cache lookup and
admission. The policy also covers planning, splitting and exact-key projections. Point lookups, browse pages, counts and
aggregate sums use the policy their caller supplies. SeekParquet reports logical
and format work; objfile's observer reports physical requests and byte-cache hits,
and `objfile.Limit` bounds request concurrency. See the
[reader API](../../reader/README.md) and [objfile API](../../objfile/README.md).

**Typed rows.** A row is `schema.Row[P]`: its key and the producer's payload `P` (`localfs.Entry`, `s3.Object`), so
an S3 row carries no filesystem slots and the reverse. The producer defines `P` and its `schema.Schema[P]`
beside its code: columns as accessors of `P`, the logical size the router cuts parts by, the heap bytes the
budget counts, and the spill codec ([shared payload delta helper](ordering.md#payload-delta-codec)). The order stage and the router are generic over `P`; the pipeline
(`inventory`) never names it. Two places do, each where `P` is known (Go has no generic methods): a provider's
opener binds the provider to its schema (`bind.Provider[R, P]`, which erases the range type), and the
command's composition joins that binding with the writers (`registry.From`), a `Source` whose `Run`
instantiates the order stage and the router for `P`. Code that knows `P` lists the bound provider into a sink
of its own (`bind.Prepared.Count`, an unordered listing; the version counts and the totals observe the rows
before it and keep its runs, their intervals and its subtrees' ends), and `registry.Bound` adds the choice of
the run's sink.

## Goroutines and ownership

- **Workers** (`order.Options.Workers`) take ranges from a LIFO stack and call `Provider.Expand`; ranges of
  different nodes expand concurrently; in a run planned from a counted prior, a worker with nothing queued
  admits the plan's next tile when the [frontier window](ordering.md#the-frontier-window) allows it, else
  waits there holding no range. A worker never waits on child work: children only become claimable.
- **One drainer** (the goroutine that called `order.Run`) walks the node tree depth-first and calls the sink
  (the router) with contiguous ascending segments. It expands a queued range itself when it needs it and no
  worker has claimed it, so a full buffer cannot deadlock the walk.
- **Publication**: with a journal (a resumable object store with an output directory), each encoder goroutine publishes its part when it closes,
  after the previous part's publication (a channel per part keeps ordinal order): journal record, then
  rename. That chain is the one ordered committer; the journal's append is a synchronous call. See [durability.md](durability.md).
- **Encoders**: the router starts one goroutine per open part, at most `Encoders` at a time (a semaphore
  channel), each with its own writer and zstd encoder, fed through a bounded channel. When fewer parts than
  encoders are open, a part encodes a page's columns on several goroutines; the bytes are identical.
- **Ownership.** A slice passed to `Emitter.Rows` belongs to the order stage from then on; the provider must not
  touch it. Segments handed to the sink belong to the router until the encoder has written them. parquet-go
  copies byte-array values, so rows may alias provider buffers (keys are zero-copy views into a per-page or
  per-directory arena). Anything that outlives a part (its min and max key) is cloned so it does not pin an
  arena.
- **Cancellation.** Every stage takes the `context.Context`. The first asynchronous failure (an encoder, the
  disk, the journal) cancels the pipeline's context with that error as its cause, so listing stops at once
  and `Run` returns that error. The first error stops the walk (an atomic flag,
  checked without taking `ctx`'s mutex), wakes every waiter, closes the encoders, removes temporary parts and
  is returned wrapped with its path or phase. `manifest.json`, the commit, is installed only after a complete publish.

## Errors

Errors are wrapped Go errors (`errors.Is`/`As`, cancellation causes), with types only where a caller decides
something: `*inventory.ConfigError` (an invalid value or combination, before anything is opened),
`*journal.MismatchError` (a resume asked with frozen settings changed), `*journal.VersionError` (a journal of
another build), `*dataset.InvariantError` (the publication gate or the row count found a violated invariant;
nothing is published), `*dataset.ReportError` (the report failed after the commit: the dataset stands),
`inventory.ErrComplete`, `ErrNothingToResume`, `ErrInterrupted`, and the S3 client's `*client.Error` (status,
code, request id, the bucket's region). `command`'s `explain` adds actionable flag advice. `Run`
returns the run report with every error, and `--report -` prints it on failure too (outcome
`failed` with the error).

## How a provider plugs in

Implement `source.Provider[R, P]` for a range type `R` and a row payload `P`, define `P`'s
`schema.Schema[P]`, and export a typed opener, `Open(ctx, root, Options)`, which returns the provider's opened
view: the provider bound to its schema (`Bound`, from `bind.Provider`) and, for a provider on the range engine,
`keyrange.Registered` set to the same provider (its `Listed` and the engine's optional interfaces, promoted),
with the provider's own `Locator`, `Identity`, `Capabilities`, `Report` and, on its own service, `Tariff` (see
[providers.md](providers.md)). The provider imports no flag package, registry or writer. Its registration is
one file in `internal/cli`, which registers a `registry.Factory` from `init`: the provider's flags (its own,
and the shared groups it names: the store's and range engine's), which of them a resume may change, its
secrets and its root form, the conversion of the parsed flags into the provider's options, and an `Open` that
calls the provider's and returns the view joined with `registry.From(view.Bound())`. The command derives its
flag set, help, resume rules and redaction from the registered factories and names no provider; it imports
`internal/cli`, not the provider, and `inventory` does the rest. The [provider integration checklist](providers.md#adding-a-provider)
lists reader, verifier, test and dependency touch points outside the provider directory. Restart belongs to
[the engine](range-engine.md#resume); Azure's per-expansion adapter lifetime belongs to
[its provider](providers/azblob.md#order-the-byte-order-adapter).

## Memory

One `--sort-buffer`: a byte budget for rows in flight, shared by the order stage's buffers and the encoders'
queues. Pages being parsed, the encoders' writers (admitted separately), codecs and the garbage collector are
outside it. A waiting range's bounds are copies, so a queued range never keeps the page it was cut from alive.
A dry run buffers no rows. See [ordering.md](ordering.md) for what may exceed the
budget.

## Further reading

[ordering.md](ordering.md) · [parquet-output.md](parquet-output.md) ·
[durability.md](durability.md) ·
[providers.md](providers.md) · [contracts.md](contracts.md) ·
[dependencies.md](dependencies.md) ·
[testing.md](testing.md) · [../commands/swath.md](../commands/swath.md) · [run-lifecycle.md](run-lifecycle.md) · [measurements.md](measurements.md)
