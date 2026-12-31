# Size summary rows

<a id="du-rows"></a>

Use the current TSV header or JSON member names to read a total. The machine fields keep the same spelling across sources. On a filesystem, `objects` counts non-directory entries.

## Fields

A pipe carries the total row and, with a depth, one row per prefix down to that depth. On a terminal, choose `--format tsv` or `--format jsonl` for the same machine fields. [Find where the space went](../totals.md).

| Field | Type | Meaning |
|---|---|---|
| `row_type` | string | `total` for the total, `prefix` for every other row |
| `depth` | integer | the row's level below SOURCE; 0 is the total |
| `objects` | integer | the objects under the prefix (on a filesystem, files including symbolic links and other non-directory entries) |
| `dirs` | integer | the directories below the prefix (local trees only) |
| `size` | integer | the sum of the objects' lengths, as the dataset's `size` column holds them |
| `size_missing` | integer | the objects counted that had no length (a local walk with `--metadata names`, an imported listing that did not say). A size filter cannot judge such an object: it is counted, here too, `size` is then a lower bound, and `objects` less `size_missing` are known to match |
| `allocated_bytes` | integer | the sum of filesystem-reported allocation for files and directories (Unix `st_blocks` × 512, Windows allocation size), omitting directory blocks under size or time filters; null for a source that has none, such as a bucket |
| `allocated_bytes_missing` | integer | the entries counted that had no allocated bytes: files, and directories whose own blocks count (every object of a bucket) |
| `max_last_modified` | string (UTC time) | the newest `last_modified` among the objects counted under the prefix, in UTC; directories, S3 delete markers and the names of a hard-linked file that is counted under another do not count; null when no object had one |
| `primary` | string | the figure `--sort size` orders by and the table puts first: `allocated_bytes` for a local tree whose listing reads blocks, and with `--allocated`; `size` for an object store, where blocks are not read (`--metadata names`), and with `--apparent-size` (`-A`) |
| `sort` | string | the order of the rows, `name` or `size` (`--sort`) |
| `links_once` | boolean | `true` when a file with several hard links is counted once, under the first of its names: a local tree listed with stat, without `-l`; `false` for a bucket, with `--metadata names` and with the stat tier on Windows, which read no links, and where an entry's links could not be read. It says how the listing counts, whatever the rows hold, and a saved dataset gives the same as the live run: its manifest records the metadata tier |
| `prefix` | string | the prefix, up to and including its `/`; the total's is the key prefix SOURCE names (`logs/2026/0` for `s3://bucket/logs/2026/0`), empty for a whole bucket or tree |

Every row has both byte figures, whichever `primary` puts first. A figure that no object under the prefix
had is null, `\N` in TSV: it is unknown, not zero. A figure that only some objects had is the sum of the ones
there were, and its `*_missing` count says how many it leaves out: for `allocated_bytes` the entries, since a
directory's own blocks count too. With `--metadata names` a local walk reads names only, so the figures for unmeasured entries are null.

An empty prefix has 0 of each figure its source has: an empty bucket's `size` is 0 and its `allocated_bytes`
null, and an empty directory's `allocated_bytes` is its own blocks (unknown where they are not read). A local directory that could not be read (the run exits 3) has null `objects`, `dirs`, `size` and
`allocated_bytes`, where an empty directory has 0; totals read from a saved dataset cannot tell that directory
apart and give it 0 files and bytes, and its own blocks on disk ([Find where the space went](../results.md#coverage-and-unreadable-entries)). `max_last_modified` is null in
all three cases, since no object under them had a time.
The byte figures are JSON numbers and can exceed 2^53; parse them as 64-bit integers, not as floating point
(JavaScript's `JSON.parse` rounds them).

## Order and provenance

TSV puts the numbers first and the prefix last, as `du` prints a size and then its path, and escapes the prefix
as [TSV](text-rows.md#tsv) escapes a key; `--no-header` leaves out its header line. JSONL has the same fields, the prefix
after `depth` (`prefix_base64`, the exact bytes in standard base64, in place of `prefix` for a prefix that is
not valid UTF-8). Totals read from a saved dataset (`swath du --from-dataset`) add a last JSONL member,
`dataset`: the directory (`path`), the listed `source`, the `schema_id`, `listing_started_at` and
`listing_finished_at`, and the listing's coverage from its manifest (`complete`, `stop_reason`, `unreadable`,
`filters`, `exclusions`; null where the manifest does not say), so a stored row still says it was not a live
listing and how complete it was. By default TSV and JSONL sort the rows by prefix in byte order, the total first and each parent
before its children (`--sort size`: the largest first among each parent's children). Select the total by
`row_type`, not by its place: `jq 'select(.row_type == "total") | .size'`. Three members depend on the source
or the data, and every other is in every row: `dirs` (a local tree's rows only), `dataset` (JSONL read from a
saved dataset) and `prefix_base64` (in place of `prefix`, for a prefix that is not valid UTF-8).

The totals are printed when the count completes. A run that fails or stops before prints none; a write failure exits nonzero. An early-closing pipe exits 0. `--report FILE` adds the total and the counts to the report's
`output.totals`.

## Prefix boundaries

Depth counts slash-delimited levels from the last slash in the source prefix. An object source ending in `logs/2026/` starts there; one ending in `logs` counts levels from the bucket root. A short key contributes only to prefixes it actually has. Depth limits the rows printed. Each ancestor includes the descendants, and files directly under the source can contribute only to the total. In a versions listing each counted version contributes an object. An S3 delete marker establishes prefixes without adding an object, length or modification time.

The terminal table indents each level by two spaces. It rounds binary sizes to three significant digits, groups counts and prints the total last with the operand as typed. Buckets use `objects` and `prefix`, filesystems `files` and `path`. Newest times are local to the second, with a dash when absent.

The archived NOAA example selected the four prefix rows for one day, by row type, then printed exact bytes and full keys (undated transcript; run date and build not recorded). [Read the original command and results](../examples/testdata/evidence/totals/noaa-prefixes.txt).

## Example

Suppose `media` contains an empty directory and two names for one file. The names tier supplies no lengths, blocks or hard-link identity. The missing counts explain exactly how much of the total was measured.

<!-- example: names -->
```bash
swath du media --metadata names --format jsonl
```

<!-- example: missing -->
```json
{"row_type":"total","depth":0,"prefix":"","objects":2,"dirs":1,"size":null,"size_missing":2,"allocated_bytes":null,"allocated_bytes_missing":3,"max_last_modified":null,"primary":"size","sort":"name","links_once":false}
```

For TSV, the header gives the field order. Select `row_type` explicitly when reading one total. Here is the full TSV header from the same depth-zero listing. The total row ends with a tab because the root prefix is empty.

<!-- example: tsv -->
```bash
swath du media --metadata names --format tsv
```

<!-- example: header -->
```text
row_type	depth	objects	dirs	size	size_missing	allocated_bytes	allocated_bytes_missing	max_last_modified	primary	sort	links_once	prefix
```
