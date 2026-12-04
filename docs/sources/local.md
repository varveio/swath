# Local and mounted filesystems

Give Swath a directory path to list everything below it, including on NFS, SMB and FUSE mounts.
A directory key ends in `/`. Files include regular files, symbolic links and devices.
A single-file source produces one entry under its own name, with the same metadata as in its parent.

## The smallest command

For a directory named `media`, print each entry's name and kind. Swath reads filesystem metadata
as your current user. It needs no account, reads no file contents and writes no inventory.

<!-- example: entries -->
```sh
swath list media --columns key,kind
```

With a file named `song`, a hard link named `copy` and an empty directory, you see both file names.

<!-- example: rows -->
```text
key	kind
copy	file
empty/	dir
song	file
```

For totals one level down, use `du` with `-d 1`. [Find where the space went](../totals.md).

## Permissions

Swath needs permission to open directories and read entry attributes. A missing or inaccessible
root stops the run before output (exit 1). On Linux, a user who cannot open the directory sees

<!-- example: locked -->
```console
$ swath list locked
stderr> swath: locked: permission denied
```

Below the root, unreadable entries make the result partial (exit 3). Stderr normally names up
to five paths and causes. With `-q` only the error summary remains, and `-qq` suppresses it.
Check the report's `outcome.unreadable` or the manifest's `coverage.unreadable`, restore access
and list again. [Unreadable entries](../troubleshooting.md#entries-could-not-be-read).

## Options for this source

| Metadata tier | When to use it |
|---|---|
| `--metadata stat` (default) | Read sizes, times and available allocation. |
| `--metadata names` | Read names and kinds. Size, time, allocation and link counts are unavailable. Size/time filters, `--allocated` and `--one-file-system` are refused. |
| `--metadata statx` (Linux) | Request creation time where available. Some filesystems omit blocks. |
| `--metadata links` (Windows) | Open each entry for link identity and count so totals can count a hard-linked file once. NTFS directory enumeration at the default tier can lag under another name or before a write is flushed. |

`--no-link-target` skips reading link targets. A symlink below the root is never followed.
A symlink source pointing to a file lists the link itself. A source pointing to a directory walks that directory.
`--no-dirs` omits directory rows while still descending. Recursive exclude globs can prune subtrees.
Other row filters leave traversal intact. The default is four workers per available CPU, capped at 64.
[Filter a listing](../filters.md#globs).

**Directory sizes.** Apparent bytes exclude directory lengths (`st_size` on Unix).
On-disk totals include directory allocation unless a size or time filter applies.
A directory row carries its own size. The source directory has no row. A listing by path has no saved allocation for that root.
A listing written from a held directory can record its device and allocation separately in
`root_directory`. Absence means unknown. [Listing metadata](../format/swath-metadata.md#the-swath-extension).

`du` leads with on-disk bytes where available. Use `-A` (`--apparent-size`) for apparent bytes or `--allocated` to require allocation.
With link identity and counts available, totals count hard-linked files once. Use `-l` (`--count-links`)
to count every name. `--max-inodes` limits how many hard-linked files Swath remembers.
[How sizes are counted](../concepts/sizes.md#how-sizes-are-counted).

## Filesystem boundaries

`-x` (`--one-file-system`) keeps the boundary directory row. On Linux it compares device numbers,
so a same-device bind mount is traversed. On macOS it checks each opened directory's volume too.
A failed volume lookup counts as unreadable and prevents descent. The ordinary `dev` and `inode` values stay as reported by stat.

On macOS, walking `/` or its alias can count Data twice, through firmlinks such as `/Users` and
through `/System/Volumes/Data`. The names in `/usr/share/firmlinks` include `/Applications`, `/Library`
and `/private`. Hard-link deduplication cannot help. Opening `System/Volumes/Data/` on this walk
triggers `firmlinks_counted_twice`. Pruning it or stopping with `-x` avoids the warning.
Use Data as the root for user files and applications, and `/` with `-x` for System.
[Commands for both volumes](../troubleshooting.md#swath-du--on-macos-shows-more-than-the-disk-holds).

Windows lists junctions and volume mount points as symlinks and never descends through them.
Targets can look like `C:/Data` or `//?/Volume{GUID}/`. Windows accepts `-x` without comparing
volumes. DFS redirects and server-side remapping of a share can still cross volumes.
The manifest records `no_dirs` and `one_file_system` in `coverage.filters` when selected.
It does not identify individual stopped directories.

## Writing a dataset

Choose a sibling directory, or a supported bucket prefix with its own credentials and local work directory.
The output cannot equal or contain the source. A new or empty output directory inside the source
is skipped and recorded in `coverage.exclusions`. Swath refuses populated output there and refuses `--overwrite` even for a new directory (exit 2). Use a new directory outside. For text output inside the source, Swath skips the file,
its temporary file and scratch directory on first and repeat runs. [Dataset destinations](README.md).

## Limits and known differences

- Restart an interrupted local listing from the beginning. It keeps no resume journal.
- Invalid UTF-8 names retain their bytes in binary Parquet keys, escaped TSV/table names and JSONL
  `key_base64` with null `key`. [Text rows](../reference/text-rows.md#text-rows).
- Unix opens long paths one component at a time without following symlinks below the root, even past
  4,096 bytes on Linux or 1,024 on macOS. A component exceeding the filesystem limit (often 255 bytes)
  still fails. Windows accepts long paths directly. Keys over 32,768 bytes are unreadable
  (`passes the limit of 32768`), including a directory's subtree. An output inside a long root
  addressed through a symlink alias can stop the run if Swath cannot safely exclude it.
- A walk observes entries over time. A file created or changed during the walk can appear or be missed. Vanished entries count in `vanished` without making coverage partial.
  `vanished_dirs` includes directories and entries the native Linux engine could not type.
  Check `coverage.vanished_dirs` for possible moved subtrees or an automount returning `ENOENT`.
  A lost or replaced Windows root is an open error.

See the [macOS volume checks of 2026-11-23](../internals/measurements.md#macos-volume-boundary-checks-2026-11-23)
and [Windows allocation checks of 2026-11-25](../internals/measurements.md#space-on-disk-in-a-windows-directory-listing-2026-11-25).
