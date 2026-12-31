# Filter a listing

<a id="filter-rows"></a>

Select the names, sizes, times or storage classes you want before Swath writes or totals the rows. Use the saved coverage record to tell someone else exactly what you included.

## Before you begin

Use the [media directory from Your first inventory](first-inventory.md#1-make-a-directory-to-list) and a new sibling destination named `selected`. Each live run reads metadata again. For an object store this can incur listing charges for the bucket owner or the requester on a requester-pays bucket.

<a id="globs"></a>

## 1. Match names below the source

Quote patterns so the shell passes them to Swath. An include without a slash matches a basename at any depth. An exclude wins even when an include also matches. This command prints the complete set of qualifying names and lengths.

<!-- example: match -->
```bash
swath list media --include '*.txt' --exclude 'photos/**' --columns key,size
```

<!-- example: names -->
```text
key	size
notes.txt	4
```

The include drops `notes.txt.bak`. The exclude drops the photo directory's contents. A directory's own row is matched separately. Multiple includes (globs or regular expressions) are alternatives. Size, time and class conditions must all hold. Patterns match relative to the source, while an object-store row retains its full key.

<a id="sizes-times-and-storage-classes"></a>
<a id="filters-before-counting"></a>

## 2. Save the bounded result

Choose inclusive size or modification-time bounds, or combine them with the name filters. The command reads local metadata again and writes the selected rows and coverage to `selected`. Anyone with access to the dataset can see those names.

<!-- example: save -->
```bash
swath list media --include '*.txt' --exclude 'photos/**' --min-size 4 -q -o selected
swath show selected
```

The source path starts with your current directory, shown here as a placeholder. Your listing interval will differ.

<!-- example: scope -->
```text
selected: complete
  source    {{workdir}}/media (whole tree)
  listed    2026-12-01 10:01:02 to 10:01:03 UTC (0.1s)
  contents  1 entry, 4 B; keys "notes.txt" .. "notes.txt"
  coverage  nothing unreadable; filtered: include=*.txt, exclude=photos/**, min_size=4; no exclusions
```

- Size bounds accept binary units (`1M`, `1MiB`) and decimal units (`1MB`). An object of unknown size passes one, and a total counts it in `size_missing`. An S3 delete marker never matches.
- Time bounds accept a date (`2026-01-01`, the whole day in UTC), a time with `Z` or an offset, and `now-7d`, counted back from the invocation. [Every form](commands/swath.md#times). A row with no modification time passes a time bound. A resumable listing keeps the instant a bound came to.
- A comma-separated or repeated storage class matches without regard to case. Use it for S3 or GCS classes or Azure Blob access tiers such as `Hot`, `Cool`, `Cold` and `Archive`. A missing class never matches.

For local rows, bounds use each entry's own length and time, including a directory's own metadata. Size and time filters still descend into directories. For a size total with either filter, Swath leaves out directories' own allocated blocks and counts the selected files. [File size and space on disk](concepts/sizes.md).

## Check it worked

The listing is complete for the three recorded rules. A whole-tree answer needs different scope. The excluded name pattern appears under `filtered`; `no exclusions` refers to skips such as an output directory inside the source. A resume preserves the filters and refuses replacements. [What a listing covers](results.md).

## Next

- <a id="regular-expressions"></a>[Choose between glob and RE2 syntax](reference/filter-rules.md#regular-expressions).
- <a id="what-narrows-the-listing"></a>[Check whether the filters avoided work](reference/filter-rules.md#what-narrows-the-listing).

- <a id="filtered-datasets"></a>[Read the recorded filter fields](format/swath-metadata.md#filtered-datasets).
