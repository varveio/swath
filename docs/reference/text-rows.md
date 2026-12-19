# Text row formats

<a id="text-rows"></a>

Use these rules to read the current `swath list` output as a stream. A column name and its meaning follow the source's registered row schema. Choose columns by name when a script reads more than one source.

## Destinations and columns

For text files use `-o NAME.tsv` or `-o NAME.jsonl`, optionally suffixed with `.gz` or `.zst`
(case-insensitive). Local names such as `x.csv`, `x.json`, `x.txt` and `x.gz` are refused
(exit 2). Other suffixes after `.tsv` or `.jsonl` (such as `rows.jsonl.zstd` and `rows.tsv.lz4`)
also give exit 2. Append `/` to select a directory of that name.
Text output refuses dataset options `--part-size`, `--part-interval` and `--part-max-rows` (exit 2).
Without `-o`, or with `-o -`, the rows go to stdout as `--format` says: `auto` (the default)
is the table on a terminal and TSV otherwise, or `table`, `tsv`, `jsonl`. Compress stdout with a pipe
(`| zstd`). The file's directory must exist; the file is written beside its name and renamed into place when
complete, replacing a previous file. A failure after the rename (the directory sync or the
report) exits nonzero with the new file in place. A file written inside the local tree it lists is left out of the listing,
with everything the run writes beside it: the file itself (a previous run's, on a repeat), its temporary
`.NAME.*.tmp` and the attempt's scratch directory ([sources](../sources/local.md)).

TSV and JSONL rows have the dataset's columns under the dataset's names, by default `key`, then `size`,
`last_modified` and the rest of the source's schema, in the schema's order
([The Swath dataset format](../format/schemas.md#schema-registry)). Columns after `last_modified` differ between sources: read them by
name, not by position. `--columns size,key` prints only those columns, in that order. The table shows a few
columns for people, with `key` last.

Values are as the dataset stores them: S3's `etag` without its quotes, integers exact, booleans `true` and
`false`, every time in UTC with six fraction digits (`2026-01-01T00:00:00.123000Z`). A null is neither an
empty string nor zero. In TSV and JSONL, times are RFC 3339 for UTC years 0000 to 9999. A time a store sends
with an offset that moves it outside them is written as `-0001-…` or `10000-…`, which strict RFC 3339 parsers
refuse.

## TSV

One header line of the column names (`--no-header` leaves it out), then one line per row, the fields separated
by tabs.

A field that is exactly `\N` is null; an empty field is the empty string. Within a field:

| Written | Stands for |
|---|---|
| `\\` | a backslash |
| `\t` | a tab |
| `\n` | a line feed |
| `\r` | a carriage return |
| `\xHH` (two lowercase hex digits) | the byte HH: every other byte below 0x20, DEL (0x7f), and every byte that is not part of valid UTF-8 |

Every other byte stands for itself. So any key round-trips, a row is always one line, and a terminal is never
sent a control byte. Split at tabs (`awk -F'\t'`, `cut`), never at runs of blanks.

## JSONL

Each line is one JSON object. Strings are escaped as `jq` writes them. Members follow the chosen column order. A missing value is JSON `null`.
In a string column, each run of bytes that are not UTF-8 is written as one U+FFFD; TSV's `\xHH` keeps them.

A local tree's `key` and `link_target` are bytes, which need not be UTF-8 and then cannot be a JSON string.
When a byte column is selected, every row has two members for it: `NAME`, the text, `null` when the bytes are not UTF-8, and
`NAME_base64`, the exact bytes in standard base64, `null` when they are UTF-8 (`key` and `key_base64`,
`link_target` and `link_target_base64`; both null when the source value is missing). The member set never changes from row
to row. No column name ends in `_base64`.

## The table

For reading on a terminal: the size in binary units, the time to the second in local time (`TZ` sets the
zone), its heading naming the zone by its abbreviation (`last_modified (CET)`), the local tree's `kind`, the
version columns with `--all-versions`, and the key last, escaped as in TSV. A local tree's key column is headed
`path`, as in `swath du`'s table, and a symbolic link's row ends in ` -> ` and its target, escaped the same way.
A missing value is `-`. TSV, JSONL and the dataset keep times in UTC.

The [summary table](du-rows.md) also puts size first and the name last, with counts between size and time.

`--columns` and `--no-header` select TSV on a terminal in `auto` mode. Explicit `--format table` refuses either option (exit 2).

## Rows in no order

Text rows come in ascending key order. `--no-sort` writes each batch of rows as the listing hands it on instead:
no row is held for the sort and nothing spills. Memory is then the pages in flight, each worker's formatted batch
and the ranges waiting to be listed, not the listing's size; a provider that reads a folder whole holds that
folder while it is handed on.
The rows are the sorted listing's, in the same format, columns and compression, to stdout or to the file: the
header line first, then each row once, whole on its own line. Their order is unspecified and changes from run to
run; with `--all-versions` a key's versions need not be adjacent. Sort the output if a reader needs key order.

Only a sorted listing checks the whole stream for a key that comes twice, as ranges that overlap would make it:
with `--no-sort` each object-store range's keys are still checked to ascend and the rows handed on are counted
against those listed, but a key that two ranges list would be written twice. A file is published only when the run
completes; on stdout the rows written before a stop or a failure stay written, and a write that fails can leave a
line cut short. Batches waiting to be written when the run stops are dropped. The run report's `features.order` is false. `--no-sort` is refused (exit 2) with a dataset
(`-o DIR` or a bucket prefix), whose parts are sorted, and with the sort's `--sort-buffer`, `--spill-budget` and
`--spill-wait-timeout`.

## Example

This Unix directory contains files named `ok` and a single non-UTF-8 byte (hex FF). The same names appear in byte order in both exports. Each TSV line is one field; the JSONL companion preserves the raw byte.

<!-- example: escapes -->
```bash
swath list media --columns key --format tsv
swath list media --columns key --format jsonl
```

<!-- example: encoded -->
```text
key
ok
\xff
{"key":"ok","key_base64":null}
{"key":null,"key_base64":"/w=="}
```

[Export listing rows](../output.md) to save the same columns in a file.

## Read a text export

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

The macro leaves `\xHH` byte escapes in the text. In SQL, `contains(replace(key, '\\', ''), '\x')` detects those escapes before unescaping. Use JSONL's base64 companion for invalid UTF-8, or keep the exact binary Parquet column.
