# Local and mounted filesystems

A path lists a directory and everything below it, or a single file as its one row. Its rows are entries:
files (every kind that is not a directory: regular files, symbolic links, devices) and directories, each
directory's key ending in `/`. Swath walks the directory through the operating system, so a mounted share
(NFS, SMB, a FUSE mount) lists as any directory does.

## The smallest command

```bash
swath du -d 1 ~/Downloads        # totals per directory, one level down
swath list ~/Downloads | head    # every entry, as TSV in a pipe
```

No account and no credentials: [Your first inventory](../first-inventory.md) walks through both and a saved
inventory.

## Permissions

Swath needs to read the directories it walks and to stat their entries; it never opens a file's contents.
A root directory that does not exist or cannot be opened (permissions) stops the run before anything is
written, with exit 1 and one line on stderr (`swath: DIR: permission denied`).

Entries below the root that cannot be read (permissions) are left out: Swath names up to five of them with
their cause on stderr and exits 3, its last line counting them; the report's `outcome.unreadable` and the
dataset's `coverage.unreadable` hold the count ([Troubleshooting](../troubleshooting.md#entries-could-not-be-read)).

## Options for this source

| Option | Effect |
|---|---|
| `--metadata names\|stat\|statx\|links` | what is read per entry: names only (no size or time), `stat` (the default), `statx`, which adds `created_at` (Linux), or `links`, which opens each entry for its link count so that `swath du` counts a hard-linked file once (Windows) |
| `--no-dirs` | omit the directories' rows (they are still walked) |
| `--no-link-target` | do not read symbolic links' targets |
| `--one-file-system` | stop at a filesystem boundary; on macOS, also stop at a different volume even when its device number matches; keep the directory row; on Windows, see below |

`swath du` leads with the space on disk, as `du` does, and also takes `-A`, `--apparent-size` (the files'
lengths instead), `--allocated` (require the space on disk) and `-l`, `--count-links`
(count a hard-linked file under each of its names; by default it counts once), and `--max-inodes`, the most
hard-linked files it remembers ([How sizes are counted](../totals.md#how-sizes-are-counted)).

On Linux, `--one-file-system` compares device numbers, like `du -x` and `find -xdev`;
a bind mount on the same device is still traversed. On macOS it also checks the containing
volume of each opened directory. A scan of `/` therefore stops at APFS Data through both
firmlinks such as `/Users` and `/System/Volumes/Data`, even when their ordinary device numbers
match System's. Selecting a directory on Data as the root scans that volume normally.
A volume identity lookup failure prevents descent and counts as unreadable, not as a confirmed boundary.
Ordinary `dev` and `inode` columns keep their original stat values. The dataset records the
`one_file_system` filter, but does not identify individual stopped directories.

On Windows a junction and a volume mount point are listed as kind `symlink`, with their target in
`link_target` (a path such as `C:/Data`, or `//?/Volume{GUID}/` for a volume), and never walked, as a
symbolic link is not, with or without `--one-file-system`. The option is accepted there and records the
`one_file_system` filter, but no device or volume is compared: the walk stops only at those two kinds of
entry. A directory the system redirects elsewhere without either (a DFS link, a folder of a network share
the server maps to another volume) is walked like any other.

`--no-dirs` and `--one-file-system` mark a dataset as not the whole directory (`coverage.filters` holds
`no_dirs` or `one_file_system`). `--one-file-system` and `--allocated` need each entry's stat: they are refused
with `--metadata names`.

A SOURCE that is a file is read as the same entry in a listing of its parent: at the `--metadata` tier, and a
symbolic link as the link (kind `symlink`, its target in `link_target`), never followed. Its key is its name.

Recursive exclude globs can prevent descent into entire subtrees ([Filters](../filters.md#globs)); other row
filters do not stop the walk. On a filesystem `--workers` defaults to 4 per CPU, at most 64.

## Writing a dataset

A directory's dataset can be written to a local directory (`-o DIR`) or to a bucket (`-o s3://...`,
`gs://...` or `az://...` with `--work-dir DIR`; see that store's page).

The output may not be the listed directory itself or contain it. A new or empty directory inside the listed
one is accepted as the output: the walk skips it and the dataset records it in `coverage.exclusions`.
`--overwrite` of an output inside the listed directory is refused (exit 2): write the dataset to a new
directory outside it. A text file inside the listed directory is left out the same way, with its temporary
and the attempt's scratch directory beside it: the rows never list the run's own output, on a first run or a
repeat.

## Limits and known differences

- A local listing keeps no journal: an interrupted one is run again, and `swath resume` does not apply.
- On macOS a walk of `/` (including a symbolic link to it, such as `/Volumes/Macintosh HD`) reaches the Data
  volume twice. The firmlinked directories (`/Users`, `/Applications`, `/Library`, `/private` and the others
  `/usr/share/firmlinks` names) are the directories under `/System/Volumes/Data`, and the walk enters them by both paths: `swath list /` lists them under both names,
  and `swath du /` counts them twice, so its total can be about twice what the disk holds. When the walk opens
  `System/Volumes/Data/`, the warning `firmlinks_counted_twice` names the cause and the commands below. Pruning
  that directory with `--exclude` or stopping at it with `-x` produces no warning. Its files have one link each,
  so counting a hard-linked file once does not catch it. Size each volume as its own
  root: `swath du -x /System/Volumes/Data` for the Data volume, which holds the users' files and the
  installed applications, and `swath du -x /` for the system volume, which stops at Data.
- Names that are not valid UTF-8 are listed with their exact bytes: escaped in TSV and the table, in
  `key_base64` (with `key` null) in JSONL ([Output](../output.md#text-rows)). A dataset's `key` column is binary for the same
  reason.
- A directory's row carries its own size (`st_size` on Unix). `swath du` counts directories separately,
  excludes their lengths from apparent file bytes and includes their own blocks in the on-disk total by default.
  A directory root has no row. Only a listing of a directory a program held open can record the root's device and allocation
  separately in [`root_directory`](../dataset.md#the-swath-extension).
- Paths longer than the system takes at once (4,096 bytes on Linux, 1,024 on macOS) are listed: such a
  directory is opened one name at a time below the root, never following a symbolic link. A key is at most
  32,768 bytes: an entry with a longer one is left out and counted as unreadable (the cause names
  `passes the limit of 32768`), a directory with everything below it. A single name longer than the
  filesystem allows (255 bytes on most) stays an error. Windows takes long paths as they are. An output
  inside such a root, named through a symbolic link to the root rather than below its own path, stops the
  run with an error instead of being left out of the listing.
- A walk is not a snapshot: entries created, changed or removed while Swath walks may or may not appear. A
  file or directory that vanishes after its parent listed it, before its stat or directory open, is no longer
  part of the tree and does not make the listing incomplete. The report counts all such entries in `vanished`
  and, within that total, directories (plus entries the native Linux engine could not type) in `vanished_dirs`;
  the dataset records the latter as `coverage.vanished_dirs`. A directory moved to somewhere the walk already passed can
  take its subtree with it, so check that count when completeness matters. A failed automount (for example,
  under `/net` on Linux without `-x`) can return `ENOENT` and count as a vanished directory, visible in that
  count. On Windows, a lost or replaced root remains an open error rather than counting its remaining
  directories as vanished.
