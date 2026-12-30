# Import

How `swath import` turns a store's own record of its keys into a dataset. What a user sees is in
[swath import](../commands/swath-import.md); the packages are in [architecture.md](architecture.md#packages).

## The pipeline

A kind finds its input and describes its rows; the rest is shared. It enters at one of three points, by the order its rows
come in ([the kinds](#the-kinds)).

| Step | What happens | Owner |
|---|---|---|
| Discover | The kind checks its SOURCE and flags, asks whether the destination can be written, and finds its input: a report's manifest and files, a table's snapshot, a finished query, an image's index. What it can refuse here leaves nothing at a new output. | `importer.Kind`, `Destination.Preflight` |
| Encode: rows in one sorted stream | They are checked one by one and encoded into parts as they come. | `Encoder.Encode` |
| Encode: files, usually in order | The [ordered pass](#the-ordered-pass) does the same for many files at once, and sorts by range when it cannot put them in order. A report in a bucket is copied to the scratch directory piece by piece, each while it is read. | `Encoder.Convert`, `sorted.Files`, `importer.Fetcher` |
| Encode: rows in no order | They are [sorted by key range](#the-fallback) with the `duckdb` command line. | `Encoder.ByRange`, `importer.Duck` |
| Publish | The parts are encoded into the output's workspace (`dataset.ImportParts`, whose presence without a manifest is how `swath show` knows a killed import), or uploaded as they are encoded; then the manifest is committed, `cuts.txt` written and what is not the dataset's removed. | `importer.Publish` |
| Account | Rows are reconciled before the commit, and the report says what was read, made and how long it took. | `importer.Result`, `sorted.Conversion` |

A run that fails before the commit leaves no dataset, and a new local output holds only its lock, so the corrected command
runs on it: `dataset.Discard` removes the parts the run moved into `data/` and nothing else there. A malformed row is found by reading it, which for all but
`hdfs-fsimage` is after the output is made. The reconciliation is in layers. A run's parts hold the rows its `Order` handed on; the rows sorted and read
back by range are equal, and so are those routed when there are splitters; and each kind but `s3-inventory`, whose manifest gives no row count, compares the rows
written with those it read or was promised.

## The ordered pass

`Encoder.Convert` starts here, with `--mode auto` or `stream` (`stream.go`). Nothing is trusted to be sorted: the kind's
`Order` checks every row.

1. **Plan.** Files whose key ranges overlap by their Parquet footers (`Files.ReadFooters`) form a group. Without footers
   (CSV, ORC), or with one that has no key statistics, every file is a group of its own.
2. **Encode.** Each group is merged into one run with parts of its own, and the groups are encoded at once. This is why
   sorted input is not read by a single thread: no split points are needed in advance, because the runs are laid end to
   end by their first keys afterwards (`Place`).
3. **Repair disorder.** A group whose rows come out of order is read again and sorted in memory.
4. **Repair overlap.** Files of runs that overlap after all, or share a key, are read again as one group.

| Constant (`sorted`) | Value | Bounds |
|---|---|---|
| `maxMerge` | 102 (`DuckBudget` / 40 MiB) | the files merged into one run, and those open at once |
| `repairRows` | 5,000,000 | the rows sorted in memory, for one group at a time |
| `DuckBudget` | 4 GiB | the bytes of those rows; and the memory the range sorts running at once share, where a `duckdb` process past its share spills |
| `MaxRanges` | 256 | the target number of key ranges: one for each 256 MiB of input, at least 16. The splitters found can give fewer |

A BigQuery result is already one sorted stream. `gcs-insights` hands it to `Encoder.Encode` alone: its pages are fetched
in parallel and encoded in order, and a row out of order fails the import. `hdfs-fsimage` makes one: its image is in no
key order, so it builds an index of the whole namespace in memory, sorts each directory in it, and encodes a walk of the
index. Memory bounds the namespace it can import, and nothing falls back.

## The fallback

An `importer.FallbackError` ends the ordered pass when a connected group of more than `maxMerge` files overlap or touch,
by their footers or once encoded, or when a group out of order has more than `repairRows` rows, or `DuckBudget` bytes of
them. Those are the kept rows' own bytes (`Schema.RowsBytes`): where `--prefix` drops most rows, each one kept also
holds the whole arena its strings are in, 256 KiB, which is not counted. With `--mode auto`, `Convert` drops the runs it
made, records the reason in the report's `fallback_reason` and sorts by range. With `stream` the import fails, and only
its error names the limit. `mode_used` has the way taken.

Nothing else falls back: a malformed row, a key or version listed twice, a file copied from a bucket
that changed or does not match the size or MD5 its manifest gives, and a cancellation fail the import, as sorting would
not mend them. So does a local S3 Inventory report's file that does not match: `load` compares the sizes before the output is
made, and the `Fetcher` checks a file's MD5 once, just before it is first read. Of the other kinds, only `gcs-inventory` has
a manifest that says anything of its files: their count of rows, which `ReadFooters` checks.

`Encoder.ByRange` cuts the keys at splitters, from a sample or from a prior dataset's cuts (`--seed-from`). When there
are splitters, one pass routes every row to its range's files; with none, the source is sorted as one range. Up to four
`duckdb` processes sort the ranges, each encoded as it lands. All order is on the key's bytes (`importer.KeyBytes`). A
sorted range found out of order is an invariant error, never repaired.

`duckdb` reads `*`, `?` and `[` in a file's path as a pattern, and takes the files that match in place of the one named.
`importer.CheckPaths` refuses such a local path before `duckdb` reads it: in `Convert`, for an ORC report in every mode,
and for a `listing` before anything is read. A file in a bucket is not refused: its copy is
named by its number, in a directory no pattern of it matches but itself. Only `read_orc` does not find it there when
`--work-dir` or OUT has such a character, and an ORC import is refused then (`importer.CheckScratch`).

## The kinds

| Kind | Input | Entry point | Sorts by range when | Its own code |
|---|---|---|---|---|
| `s3-inventory` | a report's CSV, Parquet or ORC files | `Convert` | the pass falls back, or `--mode range` | manifest, CSV and Parquet readers, ORC through `duckdb`, SQL, the order of a key's versions |
| `gcs-inventory` | a report's Parquet shards | `Convert`, through `gcsobject.Reader` | as above | manifest |
| `gcs-insights` | a query's result | `Encode` | never | the BigQuery client, the queries, the reader of result pages |
| `gcs-insights --staging` | the Parquet files BigQuery exports | `Convert`, through `gcsobject.Reader` | the pass falls back | the export and its removal |
| `hdfs-fsimage` | a NameNode image | `Encode` | never | the image decoder (`fsimage`), the index and its walk; its schema is `internal/source/hdfs`'s |
| `s3-metadata` | a snapshot of an Iceberg table | `ByRange` | always | the table's lookup and snapshot, SQL, which row of a key is current |
| `listing` | another tool's Parquet files, local | `Convert` | the pass falls back, or `--mode range` | which columns are the schema's, extra or left out, and the rules of a path and a kind |

The directory of an export is listed again after its files are deleted, for one BigQuery finishes late, at most
`removals` deletions.

`s3-metadata` has no ordered pass: the table is in no key order, and its rows are only right once the snapshot's deletes
are applied, which `duckdb`'s `iceberg` extension does.

## Adding a kind of file

A kind is one package, `internal/importer/KIND`; `gcsinventory` is the smallest. It supplies:

1. **A `Kind`**: name, help, URL schemes, `Origin` for `swath show`, and `Define`, which adds its flags to the shared
   ones, which come to its run checked and with their defaults set (`Common.Resolve`). `sorted.DefineMode`, `DefineSeedFrom` and `DefineDuckDB` are the flags of the ordering.
2. **The manifest**, read into `[]importer.File`. `sorted.NewFiles` makes the `Files`, with the `Fetcher` when they are in
   a bucket. `Kind.Inputs` names the local ones, for the command to keep `--report` off them.
3. **A row reader**, `Files.Open`. For Parquet it is `sorted.OpenParquet` with a setter for each column; call
   `ReadFooters` first.
4. **An `Order`**: `sorted.Ascending` when each key has one row. Else it checks the keys ascend (`importer.OrderError` when not, which is what is repaired), arranges or
   reduces a key's rows, and hands them on.
5. **A `sorted.Source`** for the range sort: the SELECT of the same rows, how a key's rows are sorted, and the reader of
   the sorted files. Of Parquet files, its `Input` is `Files.Open`'s reader: `Encoder.Convert` opens each file with it
   first, so that a column of the wrong type is refused also where the SELECT keeps no row.
6. **A `Produce`** that calls `Encoder.Convert`, reconciles its counts and describes the dataset with `importer.Meta`, to
   which it adds `Coverage.Consistency` and, when the source states one, `SourceTime`, never the wall clock; run it with
   `Result.Publish`.

For objects of Cloud Storage, `gcsobject.Reader` supplies 3 and 5, and the kind sets `Encoder.Order` to
`gcsobject.Checked` for 4. An input that is one sorted stream needs only a `Reader` and an `Order`, and calls `Encode`.

The report embeds `importer.Result`, which writes the closing lines; a kind with something to add to them has a `Summary`
of its own. The command adds what every report has (`importer.Envelope`).

Outside the package, for a kind whose rows have a schema there is:

- the entry in `importKinds` (`internal/command/import.go`), and `internal/command/testdata/completion.*`, which
  `UPDATE=1 go test ./internal/command -run TestCompletion` writes;
- the `Origin` constant in `reader/metadata.go`, which is the kind's name, and what its members mean in
  [the metadata reference](../format/swath-metadata.md);
- its page, `docs/commands/swath-import-KIND.md` (`UPDATE=1 go test ./internal/command -run '^TestDocs'` writes its
  options), with its row in `docs/manual-pages.tsv`, its fixture in `docs/examples/testdata/pages/commands/` and a test of
  its examples in `internal/command/import_docs_test.go`;
- its rows in [swath import](../commands/swath-import.md), in [the table above](#the-kinds) and in
  [architecture.md](architecture.md#packages);
- a SOURCE for it in `TestImportKinds` (`internal/command/import_test.go`), which fails for a kind without a
  `source_time` unless the test names why.

A new schema also touches:

- `reader/schema.go` and `reader/rows.go` (its spec, `EntryModel`, `SourceKind`, `RowsAreCurrentObjects()` and its row's Go type), their tests and `reader/README.md`;
- `reader/view/` (teach `shapeOf` and the view to read it, as for `swath/hdfs-entries/v1` and `swath/external-entries/v1`, or refuse it in `reader/view/view.go`) and `refresh/spans.go`, where `refresh` refuses schemas it cannot re-list;
- `internal/registry/registry.go`, when no provider lists it, and what `swath show` calls its rows
  (`internal/command/commands.go`);
- [Row schemas](../format/schemas.md), and the Python readers: `dataset_schema.py`, `verify.py`,
  `test_dataset_readers.py` and `scripts/ci/seekparquet_conformance.py`.
