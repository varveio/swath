# Total a saved listing

Compare directories at different depths or apply a new filter without walking the source again. Each total reads the saved rows, even if the source has moved. For a complete listing made with this build, the totals, view and formats match a live `swath du` with the same metadata, depth, order and filters. The table labels the total with the operand you gave. Saved JSONL rows also identify the dataset.

## Before you begin

Use a committed [Swath dataset](../dataset.md) in a local directory. Follow [Your first inventory](../first-inventory.md) to make `media-inventory` beside `media`. Start with a new destination. Saving over an existing dataset requires `--overwrite` and replaces it.

A dataset URL is refused by `--from-dataset` (exit 2). Copy its committed manifest and the parts it names to the same relative paths locally, or [query the initial committed parts](../query.md). For a refreshed local dataset Swath follows `CURRENT` and reads the selected row ranges.

<a id="totals-from-a-saved-dataset"></a>
<a id="5-total-the-saved-inventory"></a>

## 1. Check the listing before using its totals

<!-- example: show -->
```bash
swath show media-inventory
```

Check the source, observation interval, coverage verdict, exclusions and filters. A complete result may cover a deliberately limited scope. The example includes a filesystem boundary.

The source path starts with your current directory, shown here as a placeholder. Your listing interval will differ.

<!-- example: scope -->
```text
media-inventory: complete
  source    {{workdir}}/media (whole tree)
  listed    2026-12-01 10:01:02 to 10:01:03 UTC (0.1s)
  contents  5 entries, 20 B; keys "empty/" .. "photos/cover.txt"
  coverage  nothing unreadable; filtered: one_file_system; no exclusions
```

## 2. Total one directory

Give the path below the **original source** whose files you want to count. Use apparent bytes to compare file lengths across filesystems. This command reads only the relevant saved range. The projection prints the file count, apparent bytes and original coverage verdict.

<!-- example: subtree -->
```bash
swath du --from-dataset media-inventory media/photos -A --format jsonl |
  jq -c '[.objects, .size, .dataset.complete]'
```

<!-- example: figures -->
```text
[1,12,true]
```

Omit the source operand to total the whole listing. On a terminal a bare saved total draws the tree. Add `-d 1 --sort size` for the first level sorted largest first. Without `--from-dataset`, naming the dataset directory walks its Parquet files and metadata. A `hint:` line on stderr gives the saved-total command there. After a live total of a million entries or more, terminal hints give the save and read commands.

A file operand totals just that file. A symbolic link operand is refused (exit 2): give the path it points to. For an object store use the original bucket or container and a prefix within the saved scope. An absent prefix below the recorded source prints zeros and warns (exit 0 on a complete listing). Quiet mode suppresses that warning. A source outside the recorded scope is refused (exit 2). For a dataset listed from `/home/me/media`, the diagnostic includes `"photos": media-inventory was listed from /home/me/media; give a path below it, or no argument`.

## 3. Compare directories at one depth

Drop the source operand to read the whole saved listing. In JSONL the total comes first, then the prefix rows. This projection shows the row type, prefix, file count and apparent bytes. Quiet mode suppresses the provenance line on stderr.

<!-- example: depth -->
```bash
swath du --from-dataset media-inventory -A -d 1 --sort size -q --format jsonl |
  jq -c '[.row_type, .prefix, .objects, .size]'
```

<!-- example: depth-rows -->
```text
["total","",2,16]
["prefix","photos/",1,12]
["prefix","empty/",0,0]
```

## Check it worked

The one file under `photos/` accounts for 12 of the total 16 bytes. The remaining four belong to the notes file directly under the listed root. Stderr identifies the dataset, its source, listing time, verdict, filters and exclusions. JSONL keeps the provenance in every row. [Size summary rows](../reference/du-rows.md).

A partial dataset prints the available totals, gives the reason and exits 3. Unreadable descendants contribute nothing. The dataset records the unreadable count but omits the individual paths. A saved directory can therefore show zero files and bytes plus its own blocks where the live total showed a dash or null. Missing coverage in an older manifest means unknown.

For example, if the listing missed one directory but saved one readable byte, quiet mode still reports why the saved total exits 3. The projection shows files, apparent bytes and recorded coverage.

<!-- example: partial -->
```console
$ swath du --from-dataset partial -q -A --format jsonl | jq -c '[.objects,.size,.dataset.complete,.dataset.unreadable]'
[1,1,false,1]
stderr> swath: 1 entry could not be read when the dataset was listed: the totals leave it out
```


Hard links count once when the dataset records their identity. Use `-l` for every name. A names-only listing records no lengths, blocks or link counts. Windows stat-tier listings from before 0.4.1 without blocks fall back to lengths when read. If filters remove every row of such a stat-tier listing, the inferred primary figure can remain `allocated_bytes` even though the live run reported `size`. See [File size and space on disk](../concepts/sizes.md).

You can change depth, filters, totals options, format, header and terminal reporting (`-v`, `-q`, `--color`, `--log-format`, `--no-progress`, `--no-stats`). Relative modification times count back from the new invocation. Provider, credential, performance, limit and report options that configure a live listing are refused by name, as is `--all-versions`. Options requiring a missing column (`--allocated`, `--count-links`, `--storage-class`) are refused. An interrupted run directory is refused (exit 2) and points you to `swath show` and `swath resume`. Parts inconsistent with the schema give exit 1.

To see the whole listing in the terminal tree, omit the depth and format options.

<!-- example: bare-saved-total -->
```bash
swath du --from-dataset media-inventory
```

## Next

- [Query individual names with DuckDB](../query.md)
- [Use a listing with Varve](use-with-varve.md)
