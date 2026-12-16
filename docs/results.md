# What a listing covers

<a id="understand-your-results"></a>

A listing tells you what Swath found in a directory, bucket or prefix during one run. To decide whether
a missing file matters or a total covers the whole source, check where Swath looked and what it could
read.

## How it works

### Scope

A local directory listing covers the entries below the directory you named. Below the root, Swath records symbolic
links as entries without descending through them. It normally descends into mounted filesystems. The
`--one-file-system` filter limits that walk.

Check the selected manifest’s `source` and `scope`. A `scope.kind` of `whole` identifies the whole source. For an object store, the scope can be a [string prefix](sources/README.md#string-prefixes).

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

Swath can commit the rows it could read and exit 3. Opening that dataset with `swath show` succeeds and prints a partial verdict.

Totals from those rows are lower bounds. An unreadable directory still contributes one directory to its parent, but none of its children or their bytes. See [unreadable directories in size summaries](commands/swath-du.md#unreadable-directories) for the table and tree.

Restore access and list the directory again. [Troubleshoot unreadable entries](troubleshooting.md#entries-could-not-be-read).

A `swath diag list` sample stopped by `--max-keys`
(`partial: --max-keys reached`) is also partial even if every sampled entry was readable.

An entry that vanishes before Swath can inspect it leaves the unreadable count unchanged. A move into a directory already visited can take a whole subtree out of view. [Coverage fields](format/swath-metadata.md#coverage).

For a whole-source total, check the source, scope, coverage, filters and exclusions in the [selected manifest](format/swath-metadata.md#the-swath-extension). Treat missing or null coverage fields as unknown. The [run report](reference/run-report.md) records the verdict and unreadable count for the attempt.

### Observation time

The `listed` line spans `coverage.listing_started_at` to `coverage.listing_finished_at`. The manifest's
`published_at` dates publication.

A row's `last_modified` comes from the entry itself. A size summary's `max_last_modified` is the newest
such time under its prefix.

## Example

Suppose `media` contains a 1 KiB photo and a five-byte text file. This run reads their metadata and
writes the selected rows to a new sibling directory. The second command reads the saved manifest.

<!-- example: filter -->
```sh
swath list media --min-size 1KiB -q -o media-inventory
swath show media-inventory
```

The verdict is `media-inventory: complete`. The contents and coverage lines explain why the text file
is absent.

<!-- example: coverage -->
```text
  contents  1 entry, 1.00 KiB; keys "photo.jpg" .. "photo.jpg"
  coverage  nothing unreadable; filtered: min_size=1KiB; no exclusions
```

For this initial listing, DuckDB can read the verdict and the counts of filters and exclusions directly from the committed manifest. The one filter explains how the listing can be complete with just the photo.

<!-- example: coverage-sql -->
```sh
duckdb -csv -c "SELECT c.complete, c.stop_reason, c.unreadable,
       len(c.filters) AS filters, len(c.exclusions) AS exclusions
  FROM (SELECT extensions.swath.coverage AS c
        FROM read_json('media-inventory/manifest.json'))"
```

<!-- example: coverage-fields -->
```text
complete,stop_reason,unreadable,filters,exclusions
true,end_of_scope,0,1,0
```

## What it does not do

A live listing observes entries over time. A file added after Swath passed its directory can be absent
even from a complete listing.

A listing's `complete` verdict records how the listing ended, not a recount of the source. Swath checks
what the source returns, such as its order and scope, but cannot see an entry the source never returned.

<a id="live-and-saved-results"></a>

Reading a saved dataset leaves the source untouched and does not discover later changes. A new live
total or listing reads the source again. After an interruption, local listings and text output start
over, while journaled object-store listings can [resume](resume-and-refresh.md).

After a program promotes a refreshed range in a local dataset, `CURRENT` selects the snapshot to read.
Unchanged ranges keep their earlier observation times. A snapshot-aware reader can read just the
selected rows from each part.
[Refresh part of a saved listing](go/refresh-a-prefix.md#refresh-part-of-a-saved-listing).

## Related

- [Your first inventory](first-inventory.md)
- [Filter a listing](filters.md)
- [Read totals from a saved dataset](guide/total-a-listing.md#totals-from-a-saved-dataset)
- [Troubleshoot unreadable entries](troubleshooting.md#entries-could-not-be-read)

- <a id="sizes-and-hard-links"></a>[Interpret sizes and hard links](concepts/sizes.md#sizes-and-hard-links).
