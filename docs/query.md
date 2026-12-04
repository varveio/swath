# Query a listing with DuckDB

<a id="query-an-inventory"></a>
<a id="reading-the-output"></a>

Find the largest regular files in a saved listing. DuckDB reads the selected Parquet files locally, without opening the source files.

## Before you begin

Use Bash, jq, DuckDB and a local Swath dataset from [Your first inventory](first-inventory.md). A Swath dataset has sorted Parquet parts committed by a SeekParquet manifest with a registered schema and Swath metadata. Keep the directory stable while querying it. The example uses `media-inventory` beside the source.

<a id="check-that-an-inventory-is-complete"></a>

## 1. Check the source and scope

<!-- example: inspect -->
```bash
swath show media-inventory
```

Check the source, listed interval, verdict, unreadable count, filters and exclusions. The example is complete for one filesystem. For a whole-source answer, make sure the recorded scope and restrictions match the question. Missing fields in an older manifest mean unknown. [What a listing covers](results.md).

The source path starts with your current directory, shown here as a placeholder. Your listing interval will differ.

<!-- example: coverage -->
```text
media-inventory: complete
  source    {{workdir}}/media (whole tree)
  listed    2026-12-01 10:01:02 to 10:01:03 UTC (0.1s)
  contents  5 entries, 20 B; keys "empty/" .. "photos/cover.txt"
  coverage  nothing unreadable; filtered: one_file_system; no exclusions
```

<a id="query-an-inventory-with-duckdb"></a>

## 2. Read the initial manifest's files

If `CURRENT` exists, a snapshot-aware reader must resolve it and honor each selected row range. Reading whole files can bring back a removed name or count rows twice. A malformed pointer stops the read. Before the initial manifest commits, loose parts can look like a successful partial query. In a bucket the parts are under `data/RUN/ATTEMPT/`. A copied or remote dataset can hold unlisted parts from other attempts. A glob works only if it selects exactly the nonempty initial manifest’s files, with no extra parts. [Manifest and publication](format/manifest.md).

This Bash command checks for a pointer (including a dangling symlink), handles an empty committed listing and passes only the manifest's paths to DuckDB. The first query sorts ties by raw key. The second counts rows by kind, excluding directory lengths from the byte sum. Run it on the initial local directory you just checked.

<!-- example: largest -->
```bash
if [[ -e media-inventory/CURRENT || -L media-inventory/CURRENT ]]; then
  echo 'Use a snapshot-aware reader for this listing.' >&2
  exit 1
fi
parts=$(jq -er '.parts | arrays | length' media-inventory/manifest.json) || exit 1
if [[ $parts == 0 ]]; then
  echo 'No entries.'
else
  duckdb -csv -nullvalue NULL -c "
    SET VARIABLE paths = (SELECT list('media-inventory/' || p.path)
      FROM (SELECT unnest(parts) AS p FROM read_json('media-inventory/manifest.json')));
    CREATE TEMP VIEW listed AS
      SELECT * FROM read_parquet(getvariable('paths'), union_by_name = true);
    SELECT try(decode(key)) AS name, size FROM listed
    WHERE kind = 'file' ORDER BY size DESC NULLS LAST, key LIMIT 5;
    SELECT kind, count(*) AS entries, sum(size) FILTER (WHERE kind <> 'dir') AS file_bytes
    FROM listed GROUP BY kind ORDER BY kind;"
fi
```

<!-- example: largest-rows -->
```text
name,size
photos/cover.txt,12
notes.txt,4
notes.txt.bak,4
kind,entries,file_bytes
dir,2,NULL
file,3,20
```

A local key is binary. Plain `decode` fails on invalid UTF-8. With `try(decode(key))` the displayed name is SQL NULL and the original bytes remain available in `key`. For an object schema, select its text key directly and omit the local `kind` predicate. Reading by column name accommodates optional fields across parts. The file sum includes both names of a hard link. [Row schemas](dataset.md#schema-registry).

## Check it worked

The photo is 12 bytes. The two four-byte names refer to one file. SQL counts both names, while a [saved size total](guide/total-a-listing.md) can count that file once. A listed ETag carries provider-specific semantics. Consult the schema before using it in a comparison.

<a id="reading-text-rows-in-duckdb"></a>

### Read a text export

For a JSONL export, DuckDB infers column types. If every row has null in one column, the inferred type can be JSON. Specify its type when filtering. For example, read a local `rows.jsonl` export containing `key` and `size`, keeping the base64 companion so a non-UTF-8 name survives.

<!-- example: jsonl -->
```bash
duckdb -csv -nullvalue NULL -c "
  SELECT key, key_base64, size FROM read_json('rows.jsonl')
  ORDER BY size DESC, key;"
```

For a `rows.tsv` export of the same columns, disable quoting, name the tab delimiter and null marker, and undo Swath's escapes after splitting fields. This query reads a two-column export even when a name contains a literal backslash or tab.

<!-- example: text -->
```bash
duckdb -csv -c "
  CREATE MACRO swath_unescape(s) AS
    array_to_string(list_transform(string_split(s, '\\\\'),
      lambda p: replace(replace(replace(p, '\t', chr(9)), '\n', chr(10)), '\r', chr(13))), '\\');
  SELECT swath_unescape(key) AS name, size
  FROM read_csv('rows.tsv', delim = '\t', quote = '', escape = '',
                nullstr = '\N', header = true, types = {'key': 'VARCHAR', 'size': 'BIGINT'})
  ORDER BY size DESC, key;"
```

The macro leaves `\xHH` byte escapes in the text. In SQL, `contains(replace(key, '\\', ''), '\x')` detects those escapes before unescaping. Use JSONL's base64 companion for invalid UTF-8, or keep the exact binary Parquet column. [Text row formats](reference/text-rows.md).

## Next

- <a id="pandas-and-spark"></a>[Load these rows into a data frame](guide/read-in-python-or-spark.md).
- [Read a refreshed listing with a snapshot-aware reader](../reader/README.md#the-inventory-view).
- [Use a listing with Varve](guide/use-with-varve.md).

## To move: docs/results.md

### Inspect initial coverage in SQL

`swath show DIR` prints the coverage on one line; a program reads the same from the manifest:

<!-- example: coverage-sql -->
```bash
duckdb -c "SELECT c.complete, c.stop_reason, c.unreadable,
                  len(c.filters) AS filters, len(c.exclusions) AS exclusions
           FROM (SELECT extensions.swath.coverage AS c FROM read_json('inventory/manifest.json'))"
```

<!-- example: coverage-sql-rows -->
```text
┌──────────┬──────────────┬────────────┬─────────┬────────────┐
│ complete │ stop_reason  │ unreadable │ filters │ exclusions │
│ boolean  │   varchar    │   int64    │  int64  │   int64    │
├──────────┼──────────────┼────────────┼─────────┼────────────┤
│ true     │ end_of_scope │          0 │       0 │          0 │
└──────────┴──────────────┴────────────┴─────────┴────────────┘
```

`complete` is true when nothing is missing: the listing reached the end of its scope (`stop_reason`
`end_of_scope`) and read every entry (`unreadable` 0). Filters do not make it partial: an inventory is complete for
the filters it records, so check that `filters` and `exclusions` are empty, or that you accept them. Check too that the manifest's
`source` and `scope` are the ones you expect (`scope.kind` `whole` for the whole source), and treat a missing
field as unknown, not as 0 ([the `swath` extension](dataset.md#the-swath-extension)). Listed ETags are not portable content hashes; check the
provider's caveats in the [schema registry](dataset.md#schema-registry) before comparing inventories.

## To move: docs/guide/verify-a-copy.md

### Verify a dataset

`swath show DIR` says what a dataset holds and how completely it covers its source. To check that a copied or
moved dataset's parts are the bytes its manifest committed in the initial layout (no `CURRENT`), run this from the parent of the copied `inventory` directory, with `jq` and `sha256sum`:

<!-- example: verify-initial -->
```bash
cd inventory
jq -r '.parts[] | "\(.sha256)  \(.path)"' manifest.json | sha256sum -c
```

Each part prints `OK`, and the command exits 0, when every part matches; a part that differs prints `FAILED`
and the command exits 1. A dataset with no parts (an empty listing) has nothing to check: `sha256sum` says
`no properly formatted checksum lines found` and exits 1. Checking the format, the key order and the pages as
well takes the contributor tools in [Validating a dataset](internals/parquet-output.md#validating-a-dataset);
a `swath verify` command is tracked in [#391](https://github.com/varveio/swath/issues/391).
