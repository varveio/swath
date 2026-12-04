# Load listing rows for analysis

<a id="pandas-and-spark"></a>

Read file names and lengths into a data frame and find the largest regular files. Choose the parts from the initial manifest so a leftover file cannot add rows to the frame.

## Before you begin

Use pandas with pyarrow and a local Swath dataset such as `media-inventory` from [Your first inventory](../first-inventory.md). This directory contains sorted Parquet parts and a committing SeekParquet manifest with a registered schema and Swath metadata. Keep the dataset stable while reading. The example loads its rows into memory.

## 1. Confirm the layout and coverage

<!-- example: inspect -->
```bash
swath show media-inventory
```

Check that the verdict, source, listing interval, filters and exclusions cover the question you're asking. The example is complete for the named tree on one filesystem. An empty committed manifest represents a listing with zero rows. An interrupted run's parts by themselves establish no such result.

A local `CURRENT` selects a snapshot whose entries can reference slices of original files interleaved with patches. Use the [snapshot-aware reader](../../reader/README.md#the-inventory-view) for that layout. Even reading every named physical file in full can count removed rows.

## 2. Load only the named parts

Run this Python from the directory containing `media-inventory`. Select just the columns you need from each part. The key stays binary through sorting, including the tie between the two notes names. Decode a copy only for display.

<!-- example: frame -->
```python
import json
from pathlib import Path

import pandas as pd

root = Path("media-inventory")
pointer = root / "CURRENT"
if pointer.exists() or pointer.is_symlink():
    raise ValueError("Use a snapshot-aware reader for this listing.")

manifest = json.loads((root / "manifest.json").read_bytes())
columns = ["key", "size", "kind"]
parts = [root / part["path"] for part in manifest["parts"]]
if parts:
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

For Spark, pass the same manifest paths individually to its Parquet reader. Each executor needs access to them. For a nonempty initial listing, filter the local `kind` column to regular files, order by descending length with key as a tie-breaker, and select the key and size columns. Skip the read when the manifest declares no parts. See the [PySpark Parquet reader and worked example](https://spark.apache.org/docs/latest/api/python/reference/pyspark.sql/api/pyspark.sql.DataFrameReader.parquet.html).

## Check it worked

The frame contains three file names, including both hard links. The 12-byte cover sorts first. A local key that cannot be decoded still has its original bytes in the frame. An object-store key is already text and its schema has no local file-kind column. [Row schemas](../dataset.md#schema-registry).

## Next

- [Total the listing with hard-link accounting](total-a-listing.md).
- [Use DuckDB to query the same parts](../query.md).
