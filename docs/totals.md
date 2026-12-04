# Find where the space went

<a id="total-a-source"></a>

Find the largest files in a directory, then get a breakdown you can pass to another command.

## Before you begin

Choose a directory you can read. Use its path in place of `media`. The last step uses `awk` in a shell. To follow the example, create the [media directory from Your first inventory](first-inventory.md#1-make-a-directory-to-list).

<a id="1-find-where-the-space-went"></a>
<a id="the-view"></a>

## 1. Find the largest files

Each run reads the directory and its descendants again and prints the result. For a bucket or prefix, each run sends LIST requests that can incur charges for the bucket owner, or for you on a requester-pays bucket.

Choose `--apparent-size` to rank files by length. Without an option, this build ranks a directory’s contents by space on disk (0.4.0 ranks by length); `--allocated` requires that figure for every entry.

<!-- example: tree -->
```sh
swath du --apparent-size media
```

Here are the rows from a 100-column, 24-line terminal. Your dates and time zone will differ.

<!-- example: tree-rows -->
```text
size  files  share                        newest          path
16 B      2   100%  ████████████████████  2026-12-04 UTC  media
12 B      1  75.0%  ███████████████       2026-12-04        photos/cover.txt
 4 B      1  25.0%  █████                 2026-12-04        notes.txt
```

Start at the root line, then read the indented lines under it. The largest file, `photos/cover.txt`, accounts for three quarters of the directory's file bytes. A directory with a single child can share a line with that child.

The view expands the largest branches that fit on your terminal. A bar shows each entry's share of the whole source. The date is the newest file modification under that entry. A line ending in `(N more)` groups the remaining children. An empty directory may have no line of its own.

<a id="how-sizes-are-counted"></a>
<a id="apparent-and-allocated-bytes"></a>
<a id="hard-links"></a>

Read about [apparent bytes, allocation and hard links](concepts/sizes.md).

<a id="totals-per-prefix"></a>

## 2. Compare directories at one depth

<!-- example: depth -->
```sh
swath du --apparent-size -d 1 --sort size media
```

<!-- example: depth-rows -->
```text
size  files  dirs  newest (UTC)         path
12 B      1     0  2026-12-04 10:00:00  photos/
 0 B      0     0  -                    empty/
16 B      2     2  2026-12-04 10:00:00  media (total)
```

Read the terminal table from the top. At depth one, each directory directly under `media` gets a row. The largest comes first, and the total comes last. Depth limits the rows you see. Each directory still includes everything below it, so adding a child row to its parent counts those bytes twice.

## 3. Pipe the breakdown

A pipe receives tab-separated rows with the total first and a header that names the columns. Use `awk` to select just the prefix rows. Field 13 is `prefix` and field 5 is `size` in the header. They give the directory path and the sum of file lengths in bytes.

<!-- example: pipe -->
```sh
swath du --apparent-size -d 1 --sort size media | awk -F '\t' '$1 == "prefix" {print $13, $5}'
```

<!-- example: prefix-rows -->
```text
photos/ 12
empty/ 0
```

## Check it worked

The two directories account for 12 B. The other 4 B belong to `notes.txt` directly under `media`. It contributes to the total even though it has no directory row of its own. With a bare command in a pipe, you get just the total. On a terminal, any explicit depth (even zero), sort or format switches from the tree to tabular or machine output.

<a id="entries-that-could-not-be-read"></a>

An exclamation mark beside a size in the tree means a directory could not be read. Check the warning before relying on that branch or the total. See [Coverage and unreadable entries](results.md#coverage-and-unreadable-entries).

<a id="filters-before-counting"></a>

[Filter before counting](filters.md) to restrict the rows included at every depth.

### Read the rest of the tree

The tree indents children two spaces and rounds large counts to three significant digits. The root date names the local time zone (`TZ`). A folded line gives the remaining children's count, combined bytes and newest time. Swath can omit a zero-byte fold unless it contains an unreadable directory, so the displayed counts need not add up.

When space on disk leads, a shared line includes the first directory's own blocks. A fold also accounts for the parent's blocks. If all children have lines of their own, their sizes can fall short of the parent by those blocks.

The view keeps the header and closing totals on screen. A child below 0.5% of the total (more on a short terminal) stays folded even if there's room for another line. On narrow terminals the bar shrinks, then the share and date disappear. A long path keeps its end and loses characters in the middle. Deeply nested lines or very narrow terminals can still wrap. The line below the tree gives the unabridged count and both byte measures when available. Quiet mode omits it. Color follows `--color` and `NO_COLOR`.

For a larger example, the recorded NOAA day prefix held 5,252 objects totaling 383 GiB (undated transcript; run date and build not recorded). [Read the original 100-column, 24-line terminal transcript](examples/testdata/evidence/totals/noaa-tree.txt).

## Next

- [Draw the same tree from Go](go/summarize-a-walk.md#draw-the-view-as-swath-du-does) with columns of your own.
- [Read the size and allocation rules](concepts/sizes.md) for directory blocks, missing values and hard links.
- <a id="totals-from-a-saved-dataset"></a>[Total a saved listing](guide/total-a-listing.md) to compare depths without another walk.
- [Look up the summary fields](reference/du-rows.md) for scripts that consume TSV or JSONL.
