# What a listing covers

<a id="understand-your-results"></a>

A listing tells you what Swath found in a directory, bucket or prefix during one run. To decide whether
a missing file matters or a total covers the whole source, check where Swath looked and what it could
read.

## How it works

### Scope

A local directory listing covers the entries below the directory you named. Swath records symbolic
links as entries and never follows them. It normally descends into mounted filesystems. The
`--one-file-system` filter limits that walk.

For an object store, the scope can be a string prefix. The prefix `logs` includes keys under both
`logs/` and `logs-old/`. Use `logs/` to leave out `logs-old/`.

<a id="check-that-an-inventory-is-complete"></a>
<a id="entries-that-could-not-be-read"></a>

### Coverage and unreadable entries

A verdict of `complete` means Swath reached the end of the recorded scope with no unreadable entries.

A filter selects which entries belong in the result. An exclusion records something Swath skipped by
design, such as its own output directory inside the source. Both are compatible with a complete
listing.

If Swath cannot open a directory below the root, the directory's name can still appear, but its
contents are missing. One unreadable directory can therefore hide many files. If the root itself cannot
be opened, listing fails with exit 1.

Swath normally names up to five unreadable entries on stderr. It commits the rows it could read and
exits 3. Opening that dataset with `swath show` succeeds and prints a partial verdict.

Totals from those rows are lower bounds. A `swath diag list` sample stopped by `--max-keys`
(`partial: --max-keys reached`) is also partial even if every sampled entry was readable.

An entry can vanish between reading its parent and opening it or checking its metadata. That leaves
the unreadable count unchanged. The manifest’s `coverage.vanished_dirs` counts vanished directories
and, on Linux, entries whose type Swath could no longer determine. A move into a directory already
visited can take a whole subtree out of view.

If Swath cannot read a symbolic link’s target text, the link keeps its row and adds nothing to the
unreadable count.

For a whole-source total, check the source address and scope, then look for complete coverage with
empty filters and exclusions. In the selected manifest, `coverage.stop_reason` can be `end_of_scope`
even when `coverage.unreadable` is positive and `coverage.complete` is false.
The run report records the verdict in `outcome.complete` and the count in `outcome.unreadable`.
[Run report](reference/run-report.md).

When reading an older manifest, treat a missing or null coverage field as unknown. A missing
filter list cannot establish that all rows were selected.
[Listing metadata](dataset.md#the-swath-extension).

### Observation time

The `listed` line spans `coverage.listing_started_at` to `coverage.listing_finished_at`. The manifest's
`published_at` dates publication.

A row's `last_modified` comes from the entry itself. A size summary's `max_last_modified` is the newest
such time under its prefix.

## Example

Suppose `media` contains a 1 KiB photo and a five-byte text file. This run reads their metadata and
writes the selected rows to a new sibling directory. The second command reads the saved manifest.

<!-- results-commands:begin -->
```sh
swath list media --min-size 1KiB -q -o media-inventory
swath show media-inventory
```
<!-- results-commands:end -->

The verdict is `media-inventory: complete`. The contents and coverage lines explain why the text file
is absent.

<!-- results-coverage:begin -->
```text
  contents  1 entry, 1.00 KiB; keys "photo.jpg" .. "photo.jpg"
  coverage  nothing unreadable; filtered: min_size=1KiB; no exclusions
```
<!-- results-coverage:end -->

## What it does not do

A live listing observes entries over time. A file added after Swath passed its directory can be absent
even from a complete listing.

<a id="live-and-saved-results"></a>

Reading a saved dataset leaves the source untouched and does not discover later changes. A new live
total or listing reads the source again. After an interruption, local listings and text output start
over, while journaled object-store listings can [resume](resume-and-refresh.md).

After a program promotes a refreshed range in a local dataset, `CURRENT` selects the snapshot to read.
Unchanged ranges keep their earlier observation times. A snapshot-aware reader can read just the
selected rows from each part.
[Refresh part of a saved listing](library.md#refresh-part-of-a-saved-listing).

## Related

- [Your first inventory](first-inventory.md)
- [Filter a listing](filters.md)
- [Read totals from a saved dataset](totals.md#totals-from-a-saved-dataset)
- [Troubleshoot unreadable entries](troubleshooting.md#entries-could-not-be-read)

## To move: docs/concepts/sizes.md

### Sizes and hard links

`size` is a file's apparent size, its length, or an object's length. `allocated_bytes` is the space the
filesystem reports on disk. Directory allocation contributes to on-disk totals. Apparent file bytes
exclude directory lengths. Object stores have no allocation figure.

A listing has one row per name. Where the metadata supplies device, inode and link count (`dev`,
`inode`, `nlink`), the default size summary counts a hard-linked file once.
[How sizes are counted](totals.md#how-sizes-are-counted).
