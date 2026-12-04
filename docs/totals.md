# Find where the space went

<a id="total-a-source"></a>

Find the largest files in a directory, then get a breakdown you can pass to another command.

## Before you begin

Choose a directory you can read. Use its path in place of `media`. The last step uses `awk` in a shell. To follow the example, create the [media directory from Your first inventory](first-inventory.md#1-make-a-directory-to-list).

<a id="1-find-where-the-space-went"></a>
<a id="the-view"></a>

## 1. Find the largest files

Each run reads the directory and its descendants again and prints the result. For a bucket or prefix, each run sends LIST requests that can incur charges for the bucket owner, or for you on a requester-pays bucket.

Choose `--apparent-size` to rank files by length. Without an option, this build ranks a local tree by space on disk (0.4.0 ranks by length); `--allocated` requires that figure for every entry.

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

- [Draw the same tree from Go](library.md#draw-the-view-as-swath-du-does) with columns of your own.
- [Read the size and allocation rules](concepts/sizes.md) for directory blocks, missing values and hard links.
- <a id="totals-from-a-saved-dataset"></a>[Total a saved listing](guide/total-a-listing.md) to compare depths without another walk.
- [Look up the summary fields](reference/du-rows.md) for scripts that consume TSV or JSONL.

<details>
<summary>Prefix memory limits and live unreadable-directory diagnostics</summary>

## To move: docs/commands/swath-du.md

### Memory per prefix

The totals take memory for each distinct prefix, never for each object: about 150 bytes a prefix. A run that
would hold more than `--max-prefixes` (1,000,000 by default) fails rather than print partial totals; raise it
for a deep `-d` over a wide tree. It counts the prefixes of every depth down to `-d` and the total's own row:
`swath du -d 1` over two prefixes holds 3, and the error's `at depth N` is that `-d`. The view does not fail there: it keeps fewer levels and says so on stderr
(`levels below depth N are left out: more prefixes than --max-prefixes 1,000,000`).

## To move: docs/results.md

### Live unreadable-directory diagnostics

What Swath cannot read, such as the contents of a directory without read permission, adds nothing to the
totals: no files, no bytes, no subdirectories. The directory itself was seen in its parent, so it still counts
in its parent's and the total's `dirs`. Swath prints the totals of the rest, names the directory on stderr
(relative to SOURCE) and exits 3 ([exit codes](reference/exit-codes.md)). In the table, a directory it could not
read shows `-` for its size and counts, where an empty directory shows 0; in TSV and JSONL its counts and both
figures are null.

Here `media` has gained a directory `private/` that the user running `swath` cannot read (`chmod 000`); the total
counts it among 6 directories, and its files are missing:

<!-- example: unreadable-table -->
```text
$ swath du -d 1 media
 on disk  files  dirs  newest (CET)         path
 788 KiB      2     0  2026-11-02 10:30:00  archive/
6.12 MiB      3     2  2026-11-02 10:30:00  photos/
       -      -     -  -                    private/
29.6 MiB      1     0  2026-11-02 10:30:00  videos/
36.5 MiB      6     6  2026-11-02 10:30:00  media (total)
  36.5 MiB on disk in 6 files · 100 MiB of data
swath: warning: unreadable entries:
  private: permission denied
  partial: 1 unreadable entry; 6 files, 6 directories, 36.5 MiB on disk in 0.0s
```

The view marks with `!` after the size every line whose sums leave out such a directory, at or below it, and
says so in one line under it instead of naming them; `-v` names them:

<!-- example: unreadable-tree -->
```text
36.5 MiB !      6   100%  ████████████████████  2026-11-02 CET  media
...
4.00 KiB !      0   0.0%                                          (1 more)
  36.5 MiB on disk in 6 files · 100 MiB of data
! 1 directory could not be read (marked ! above); -v lists them
  partial: 1 unreadable entry; 6 files, 6 directories, 36.5 MiB on disk in 0.0s
```

Under `-q` the last line says it instead: `swath: 1 entry could not be read and is missing from the output`.
A symbolic link whose target cannot be read, and a file removed during the walk, do not make the totals
incomplete ([Troubleshooting](troubleshooting.md#entries-could-not-be-read)).

### Reproduce the warnings on a small directory

Suppose the unprivileged user running Swath can see the name `locked/` directly under `media` but lacks permission to enter it. The table prints the directory with unknown counts and a total that includes the directory itself. In ordinary mode stderr names it and the command exits 3.

<!-- example: denied-table -->
```bash
swath du media -A -d 1 --format table
```

<!-- example: denied-rows -->
```text
size  files  dirs  newest (UTC)         path
   -      -     -  -                    locked/
 0 B      0     1  -                    media (total)
```

The tree marks every affected displayed line with `!`. Here is the closing diagnostic from a 100-column, 24-line terminal. Use `-v` to see the names.

<!-- example: denied-tree -->
```bash
swath du -A --color never media
```

<!-- example: denied-warning -->
```text
! 1 directory could not be read (marked ! above); -v lists them
  partial: 1 unreadable entry; 0 files, 1 directory, 0 B in 0.0s
```

A script can retain the rows in quiet mode. The command still exits 3 and prints this warning to stderr.

<!-- example: denied-quiet -->
```bash
swath du media -A -d 1 --format jsonl -q > partial.jsonl
```

<!-- example: quiet-warning -->
```text
swath: 1 entry could not be read and is missing from the output
```

</details>
