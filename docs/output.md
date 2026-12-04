# Export listing rows

<a id="output"></a>

Write one row per name with the columns a script needs. Choose a terminal table for inspection, TSV for a pipe or a compressed file to share.

## Before you begin

Choose a readable directory such as the [media directory from Your first inventory](first-inventory.md#1-make-a-directory-to-list). Work in its parent. The example needs a shell and `gzip`. Each live command reads local metadata again. On an object store each listing sends requests billable to the bucket owner or, for requester-pays access, the requester.

<a id="choosing-an-output"></a>
<a id="text-rows"></a>
<a id="2-list-every-entry"></a>

## 1. Choose the rows and their columns

With no destination (or with `-o -`), Swath prints a table on a terminal and TSV in a pipe. A plain listing includes directories and symbolic links. To keep only non-directory names and their lengths, choose the two columns in the order you want. This selects TSV even on a terminal. Swath emits ascending key bytes and keeps each hard link's name.

<!-- example: rows -->
```bash
swath list media --no-dirs --columns size,key
```

<!-- example: preview -->
```text
size	key
4	notes.txt
4	notes.txt.bak
12	photos/cover.txt
```

Use `--format jsonl` for a JSON object per line, or `--format table` for a human-readable view. The table has its own columns. For counts and sizes grouped by directory, [total the source](totals.md).

## 2. Save a compressed export

Put the file beside `media`. Swath writes a temporary file in the destination directory and renames it into place at publication, replacing any existing file of the same name. Anyone who can read the export can see its names and selected fields. The directory must already exist.

<!-- example: export -->
```bash
swath list media --no-dirs --columns size,key -q -o rows.tsv.gz
gzip -dc rows.tsv.gz
```

The filename chooses TSV or JSONL and optional gzip or Zstandard compression. The same column selection and order apply. A compatible explicit format is allowed. To compress stdout, pipe it to a compressor. Inside a local source Swath excludes the output, its temporary file and its scratch directory. [Text row formats](reference/text-rows.md).

Choose JSONL or TSV for a one-pass export. To record coverage and query the rows repeatedly, save a Swath dataset: sorted Parquet parts and a committing manifest with a registered schema and Swath metadata in the [SeekParquet format](dataset.md).

A directory destination receives the dataset; a fresh S3, GCS or Azure Blob destination prefix also needs a local `--work-dir` for spill and run metadata. Only supported dataset runs can resume. A destination whose final component ends in `.parquet` (case-insensitive) is refused unless you add a trailing separator to select a directory explicitly. This applies to local and bucket destinations and to the directory named by `swath resume`. A file or device such as `/dev/null` cannot be a dataset directory (exit 2): rows to stdout need no `-o`, and `swath du` counts without writing. [Write a dataset to a bucket](production.md#writing-to-a-bucket).

## Check it worked

The decompressed file should have the same header and all three names in the same order as the preview. Each notes name carries four bytes.

Names, sizes and times can guide a migration or comparison. Verifying backup contents needs more than these fields. Swath itself does not copy, compare or schedule. A dataset is not a direct `rclone --files-from` input: a handoff must generate and test a compatible path list.

## Next

- <a id="tsv"></a>[Decode TSV escaping and nulls](reference/text-rows.md#tsv).
- <a id="jsonl"></a>[Read JSONL with binary names](reference/text-rows.md#jsonl).
- <a id="the-table"></a>[Read the terminal columns](reference/text-rows.md#the-table).
- <a id="reading-text-rows-in-duckdb"></a>[Query a text export in DuckDB](query.md#reading-text-rows-in-duckdb).
- <a id="du-rows"></a>[Decode size summary rows](reference/du-rows.md).
