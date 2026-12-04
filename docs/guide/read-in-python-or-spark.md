# Load listing rows for analysis

<a id="pandas-and-spark"></a>

Read file names and lengths into a data frame and find the largest regular files. Choose the parts from the initial manifest so a leftover file cannot add rows to the frame.

## Before you begin

Use pandas with pyarrow, or a PySpark session with access to the listing on every executor. Start with a local Swath dataset such as `media-inventory` from [Your first inventory](../first-inventory.md). This directory contains sorted Parquet parts and a committing SeekParquet manifest with a registered schema and Swath metadata. Keep the dataset stable while reading. The pandas example loads the selected columns into memory.

## 1. Confirm the layout and coverage

<!-- example: inspect -->
```bash
swath show media-inventory
```

Check that the verdict, source, listing interval, filters and exclusions cover the question you're asking. The example is complete for the named tree on one filesystem. The source path starts with your current directory, shown here as a placeholder. Your listing interval will differ.

<!-- example: coverage -->
```text
media-inventory: complete
  source    {{workdir}}/media (whole tree)
  listed    2026-12-01 10:01:02 to 10:01:03 UTC (0.1s)
  contents  5 entries, 20 B; keys "empty/" .. "photos/cover.txt"
  coverage  nothing unreadable; filtered: one_file_system; no exclusions
```

An empty committed manifest represents a listing with zero rows. An interrupted run's parts by themselves establish no such result.

A local `CURRENT` selects a snapshot whose entries can reference slices of original files interleaved with patches. Use the [snapshot-aware reader](../../reader/README.md#the-inventory-view) for that layout. Even reading every named physical file in full can count removed rows.

## 2. Load only the named parts

For Spark, save this query beside `media-inventory` from a shell. Choose a directory without an existing `largest.sql`. The query keeps the original key bytes and sorts tied file lengths by key. For pandas, skip to the Python below.

<!-- example: largest-files -->
```bash
cat > largest.sql <<'SQL'
SELECT key, size
FROM parquetFile
WHERE kind = 'file'
ORDER BY size DESC NULLS LAST, key
LIMIT 5;
SQL
```

Start Python or PySpark in the directory containing `media-inventory`. For Spark, run the block through the assignment to `parts`, then go to step 3. Select just the columns you need from each part. The key stays binary through sorting, including the tie between the two notes names. Decode a copy only for display.

<!-- example: frame -->
```python
import json
from pathlib import Path

root = Path("media-inventory").resolve()
pointer = root / "CURRENT"
if pointer.exists() or pointer.is_symlink():
    raise ValueError("Use a snapshot-aware reader for this listing.")

manifest = json.loads((root / "manifest.json").read_bytes())
parts = [(root / part["path"]).as_uri() for part in manifest["parts"]]

if parts:
    import pandas as pd

    columns = ["key", "size", "kind"]
    rows = pd.concat(
        (pd.read_parquet(p, columns=columns, engine="pyarrow",
                         dtype_backend="pyarrow") for p in parts),
        ignore_index=True,
    )
    files = rows.loc[rows["kind"] == "file"]
    largest = files.sort_values(["size", "key"], ascending=[False, True]).head(5)
    for row in largest.itertuples():
        print(row.key.decode("utf-8", errors="backslashreplace"), row.size)
else:
    print("No entries.")
```

<!-- example: names -->
```text
photos/cover.txt 12
notes.txt 4
notes.txt.bak 4
```

## 3. Query the same parts in Spark

If `parts` is empty, the listing has no rows. Otherwise, use the Python tab in [Spark’s Parquet loading example](https://spark.apache.org/docs/latest/sql-data-sources-parquet.html#loading-data-programmatically). Pass `*parts` in place of `"people.parquet"` and keep the temporary view name `parquetFile`. Each executor must be able to read the same file URLs.

Use `Path("largest.sql").read_text()` for the SQL string in the example’s `spark.sql` call. Display the result with its `show()` method.

## Check it worked

The frame contains three file names, including both hard links. The 12-byte cover sorts first. A local key that cannot be decoded still has its original bytes in the frame. An object-store key is already text and its schema has no local file-kind column. [Row schemas](../dataset.md#schema-registry).

## Next

- [Total the listing with hard-link accounting](total-a-listing.md).
- [Use DuckDB to query the same parts](../query.md).
