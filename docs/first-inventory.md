# Your first inventory

Save a listing of a small directory, check what Swath could read, then use the saved listing to total the files. You can do all three on your machine without a cloud account.

## Before you begin

Start in an empty, writable directory on a filesystem that supports hard links. Use a Linux or macOS shell, or a Linux directory in WSL on Windows. [Install Swath](install.md) for that environment.

## 1. Make a directory to list

Make two files and an empty directory. The last command gives the notes file a second name.

<!-- example: make-media -->
```sh
mkdir -p media/photos media/empty
printf 'front cover\n' > media/photos/cover.txt
printf 'cut\n' > media/notes.txt
ln media/notes.txt media/notes.txt.bak
```

Stay in the parent of `media` for the rest of the steps. The two files contain 16 bytes between them, including their final newlines.

<a id="3-save-an-inventory"></a>

## 2. Save the names and sizes

Swath reads the entries under `media` on this filesystem. It writes their names, sizes and other metadata to a new sibling directory, `media-inventory`. Keeping the output beside `media` puts it outside the tree being listed. Anyone who can read the inventory can see those names. The source files stay in place.

`--metadata stat` records sizes and hard-link identity. Swath uses this tier by default.

<!-- example: save -->
```sh
swath list media --one-file-system --metadata stat -o media-inventory
```

Wait for the closing line that starts with `complete` and counts five entries. The new directory is a Swath dataset: it holds sorted Parquet parts and the `manifest.json` that commits them, in the SeekParquet format with a registered Swath schema and Swath metadata. Keep the manifest and parts together when you copy the directory. See [Swath dataset format](dataset.md).

<a id="4-look-at-what-you-saved"></a>

## 3. Check what the listing covers

<!-- example: show -->
```sh
swath show media-inventory
```

Check the first line for `media-inventory: complete`. The `source` line should name your `media` directory. The `listed` line gives the interval when Swath observed the entries. These two lines show what it found on the example filesystem.

<!-- example: coverage -->
```text
  contents  5 entries, 20 B; keys "empty/" .. "photos/cover.txt"
  coverage  nothing unreadable; filtered: one_file_system; no exclusions
```

The five entries are three file names and two directories, including `empty/`. The 20 B includes four bytes under each name for the notes file. The root `media` has no row of its own.

The filesystem boundary you requested appears under `filtered`. Swath would leave out the contents of a mounted filesystem beneath `media`.

If Swath cannot read a directory, it can still commit the inventory, report `partial` and exit 3. Check the reason before using its totals. See [What a listing covers](results.md#coverage-and-unreadable-entries).

## 4. Total the saved listing

Read the saved file lengths with `--apparent-size`. A depth of zero gives you one row for the entire inventory. This command reads the saved rows even if files have changed since you listed them.

<!-- example: saved-total -->
```sh
swath du --from-dataset media-inventory --apparent-size -d 0
```

On a 100-column terminal the total is on the last line. The table above it gives the size, file and directory counts, newest file time and path. The time heading is `last_modified` in 0.4.0 and `newest` from 0.5.0 (including 0.5.0-rc.1). Allocation depends on your filesystem and Swath version.

<!-- example: total-rows -->
```text
  16 B in 2 files · 16.0 KiB on disk
```

In a pipe, Swath writes a TSV header. Select the `row_type`, `objects` (files here), `dirs` and `size` columns to check the same figures in bytes.

<!-- example: pipe-total -->
```console
$ swath du --from-dataset media-inventory --apparent-size -d 0 | cut -f1,3-5
row_type	objects	dirs	size
total	2	2	16
```

## Check it worked

The total is 16 B for two files and two directories. The saved rows identify the two names for the notes file, so the total counts its four bytes once. Standard error identifies the dataset and the time of the listing.

## Next

- <a id="1-find-where-the-space-went"></a>[Find where the space went](totals.md) in a live directory.
- [Query this initial listing with DuckDB](query.md) to find the largest files in the inventory.
- [Import a listing into Varve](https://github.com/varveio/varve/blob/main/docs/guide/import-a-listing.md) to browse it from a Varve record.
- <a id="2-list-every-entry"></a>[Export individual entries](output.md#text-rows) as text rows.

<details>
<summary>More about saved totals</summary>

<a id="5-total-the-saved-inventory"></a>

## To move: docs/guide/total-a-listing.md

The saved inventory gives the totals without walking the tree:

<!-- example: bare-saved-total -->
```bash
swath du --from-dataset media-inventory
```

It prints the totals as they were when the tree was listed. Standard error gives the observation time and verdict ([`swath du`](totals.md#totals-from-a-saved-dataset)).

</details>
