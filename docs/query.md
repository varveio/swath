# Query a listing with DuckDB

<a id="query-an-inventory"></a>
<a id="reading-the-output"></a>

Find the largest regular files in a saved listing. DuckDB reads the selected Parquet files locally, without opening the source files.

## Before you begin

Use Bash, jq, DuckDB and a local Swath dataset from [Your first inventory](first-inventory.md). Keep the directory stable while querying it. The example uses `media-inventory` beside the source.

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

A refreshed snapshot can select slices of a part. Read it with a snapshot-aware reader. For an initial dataset, use the files named by its committed manifest. A glob is safe only if it selects exactly the files in a nonempty initial manifest. [Manifest and publication](format/manifest.md).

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

A local key is binary. Plain `decode` fails on invalid UTF-8. With `try(decode(key))` the displayed name is SQL NULL and the original bytes remain available in `key`. For an object schema, select its text key directly and omit the local `kind` predicate. Reading by column name accommodates optional fields across parts. The file sum includes both names of a hard link. [Row schemas](format/schemas.md#schema-registry).

## Check it worked

The photo is 12 bytes. The two four-byte names refer to one file. SQL counts both names, while a [saved size total](guide/total-a-listing.md) can count that file once. A listed ETag carries provider-specific semantics. Consult the schema before using it in a comparison.

<a id="reading-text-rows-in-duckdb"></a>

For TSV and JSONL, [read a text export with DuckDB](reference/text-rows.md#read-a-text-export).

[Compare the version columns with the recorded NOAA rows](measurements/listing-runs.md#noaa-prefix-and-interrupted-runs).

## Next

- <a id="pandas-and-spark"></a>[Load these rows into a data frame](guide/read-in-python-or-spark.md).
- <a id="verify-a-dataset"></a>[Verify a copied listing](guide/verify-a-copy.md).
- [Read the selected rows of a refreshed listing](format/manifest.md).
- [Use a listing with Varve](guide/use-with-varve.md).
