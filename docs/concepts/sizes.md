# File size and space on disk

<a id="how-sizes-are-counted"></a>

A file can be 64 MiB long and occupy no data blocks. To rank downloads by the bytes a reader would receive, choose apparent size. To see where a filesystem reports allocating blocks, choose space on disk.

## How it works

<a id="apparent-and-allocated-bytes"></a>

**Apparent bytes** (`size`) measure a file's length or the length an object store reports. A local directory row carries its own length and modification time. Neither measures its descendants. Exclude directory rows when adding file lengths in SQL.

**On disk** (`allocated_bytes`) measures the allocation the filesystem reports. Unix reports it in 512-byte units (`st_blocks`). A directory below the source contributes its own blocks to its row and its ancestors. A size or time filter leaves directory blocks out of totals. Under `--one-file-system`, a mount point's own blocks can still count even though Swath leaves out its contents.

A listing by path has no row for the source directory. Its on-disk total omits that directory's blocks, which Unix `du -sB1` normally counts. A program listing a directory it holds open can record root allocation separately in `extensions.swath.root_directory.allocated_bytes` when known. See the [listing metadata](../format/swath-metadata.md#the-swath-extension).

Swath 0.4.0 led with file lengths and counted only file blocks. This build leads with on-disk space for local listings that read allocation. The tree and table show the chosen figure and sort by it with `--sort size`. The closing local summary includes the other figure. Use `-A` or `--apparent-size` for lengths. The run report records the choice in `output.totals.primary` and its reason in `output.totals.primary_reason`. [Run report](../reference/run-report.md).

**Missing measurements.** Object stores report length alone. A local names-only listing reads neither lengths nor blocks. An unknown value appears as null in JSON, as a dash in the table, or as `on disk unknown` in the summary. A partial sum with missing allocations is a lower bound, shown with `>=`. Linux filesystems can omit block counts even at the statx tier. Explicit `--allocated` requires allocation for each counted entry and fails if a required value is missing. The names tier refuses that option (exit 2).

<a id="sizes-and-hard-links"></a>
<a id="hard-links"></a>

**Hard links.** A listing has one row per name. When device (`dev`), inode (`inode`) and link count (`nlink`) identify a multiply linked file, a total attributes it to the first matching name in byte order. Summing the rows in SQL counts every name, as does `-l` (`--count-links`). With no link counts, including at the names tier, every name counts. A symbolic link counts as its own entry with its own length. The walk does not follow it.

On Windows the stat tier reads file allocation from the directory listing and opens each directory for its own allocation, which can be missing. NTFS's per-name figures can lag writes or be stale under another hard link. The links tier opens and closes each entry for attributes, without reading its contents or following links or junctions. It obtains current length, allocation and link count; the volume identity (`dev`) comes from the directory listing at both tiers. An entry the links tier cannot open, such as one denied or pending deletion, is left out and counted unreadable. Without usable identity, including on FAT or exFAT without file IDs, each name counts and `links_once` is false. See [Local and mounted filesystems](../sources/local.md).

## Example

Suppose `media/song` holds three bytes and `media/copy` is a hard link to it. On a Unix filesystem, compare the file count and apparent bytes with and without counting names separately. Both commands read local metadata.

<!-- example: links -->
```bash
swath du media -A --format jsonl | jq -c '[.objects, .size, .links_once]'
swath du media -A -l --format jsonl | jq -c '[.objects, .size, .links_once]'
```

<!-- example: counts -->
```text
[1,3,true]
[2,6,false]
```

The first total attributes all three bytes to `copy`. The second counts three bytes under each name.

## What it does not do

Allocation cannot predict how much deleting a file would free. Sparse files, compression, inline data and cloud placeholders can reduce allocation below length, even to zero. Rounding or preallocation can increase it. A small NTFS file stored in its MFT record reports length rounded up to eight bytes despite occupying no separate cluster. Compressed and sparse sizes reflect writeback. Network filesystems can report synthetic allocation.

Shared extents count under each file that references them, including APFS clones and Btrfs or XFS reflinks. The total can exceed capacity. On macOS a walk from `/` can reach Data through firmlinks and again under `/System/Volumes/Data`. Measure each volume separately with `-x`. Object length alone cannot price storage classes, minimum durations, versions or replication.

Deduplication uses about 100 bytes per multiply linked file. At the default limit, the first file over it stops the run (exit 1, no totals). Its final message is `swath: the tree has more than 1,000,000 files with several hard links, which swath du counts once each: run it again with -l to count every name, or with --max-inodes N to remember more of them (about 100 MB a million)`.

For example, with two multiply linked files and a limit of one, the same refusal gives the smaller limit. Raising the limit requires enough memory. Counting every name changes the answer.

<!-- example: inode-limit -->
```console
$ swath du media --max-inodes 1 --format tsv --no-stats
stderr> swath: the tree has more than 1 file with several hard links, which swath du counts once each: run it again with -l to count every name, or with --max-inodes N to remember more of them (about 100 MB a million)
```

## Related

- [Find where the space went](../totals.md)
- [Total a saved listing](../guide/total-a-listing.md)
- [Interpret missing values in summary rows](../reference/du-rows.md)
