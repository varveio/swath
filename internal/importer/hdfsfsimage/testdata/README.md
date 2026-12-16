# HDFS test fixtures

Real NameNode checkpoints ("fsimage" files) and two independent listings of the same namespace,
written by [`scripts/ci/hdfs-local.sh`](../../../../scripts/ci/hdfs-local.sh) (with
`hdfs-local.py`) against a throwaway Hadoop 3.4.3 in Docker (`apache/hadoop`, pinned by digest in
the script). Nothing here was written by hand or by Swath. Layout version -67, magic `HDFSIMG1`.

Every variant sets `dfs.replication=1`, `dfs.blocksize=1048576` (1 MiB) and
`dfs.namenode.fs-limits.min-block-size=1024`; `meta.json`'s `settings` lists what a variant adds.
Each variant is a fresh cluster, so IDs and timestamps differ between variants and regenerations;
the namespace does not, except that `ec` adds `/ec`. Tests derive their expectations from the
files, never from numbers in this document.

To regenerate (about 2 minutes a variant; Docker, bash 4.4+, `jq`):

```sh
WIDE=500 scripts/ci/hdfs-local.sh internal/importer/hdfsfsimage/testdata/emulator plain parallel unsupported-codec
rm internal/importer/hdfsfsimage/testdata/emulator/parallel/oiv-delimited.tsv   # not checked in
```

The script fails, and its output is not to be used, when a namespace case ended `not-possible`
(unless `ALLOW_NOT_POSSIBLE` names it), the image's summary does not name the variant's codec (or
sub-sections), a file meant to be open is not open with its blocks at the save, or the two oracles
disagree on paths, kinds, lengths, owners or groups. `WIDE` is the number of files in `/wide`
(default 3000; these fixtures use 500).

## Layout

`emulator/VARIANT/` for `plain`, `parallel` and `unsupported-codec`. The script also writes
`compressed` and `ec`, which CI's emulator job reads; they are not checked in (the zlib and
erasure-coded paths have synthetic tests).

| File | What it is |
|---|---|
| `fsimage` | The newest `fsimage_N` of the NameNode's `current/` after `hdfs dfsadmin -saveNamespace` in safe mode, copied byte for byte. |
| `VERSION` | The storage `VERSION` file beside it (`namespaceID`, `clusterID`, `blockpoolID`, `cTime`, `layoutVersion`; Java properties). |
| `oiv-delimited.tsv` | `hdfs oiv -p Delimited` of that `fsimage`: oracle 1. Checked in for `plain` only. |
| `live-listing.jsonl` | The live NameNode walked through WebHDFS in the same quiesced state: oracle 2. |
| `meta.json` | `hadoop_version`, `image`, `variant`, `expect` (`listing`, or `unsupported_codec`: the image must be refused), `settings`, `wide_files`, `fsimage_name`, `open_files` (`path`, `oiv_blocks`: the blocks the image holds for each file left open), `cases` (`status` `done` or `not-possible`, with `detail` then) and `rejected_names` (what HDFS refused, with its message). |

`unsupported-codec` has only `fsimage`, `VERSION` and `meta.json`: an image saved with
`SnappyCodec`, which a decoder must refuse; its namespace is `/` and `/refused`. The setting is
`dfs.image.compression.codec`; `dfs.image.compress.codec` is silently ignored. `Lz4Codec` cannot
save in this image (no `lz4-java` on the classpath).

### `live-listing.jsonl`

One JSON object per line; the root (`path` `/`) first, the rest sorted by the UTF-8 bytes of
`path`. The walk is `GETFILESTATUS /` and then `LISTSTATUS` on each directory; a symlink is never
followed and `.snapshot` never entered, so snapshot-only paths are absent. Keys:

| Key | Meaning |
|---|---|
| `path` | Absolute path; no trailing slash but for the root. |
| `type` | `FILE`, `DIRECTORY` or `SYMLINK`. |
| `length` | Logical length: the block lengths the NameNode knows, summed; 0 for directories and symlinks. |
| `mtime_ms`, `atime_ms` | Milliseconds since the epoch. |
| `perm` | Octal as WebHDFS prints it (`755`, `1777`); with an ACL the group digit is the ACL mask. |
| `owner`, `group` | Strings. |
| `repl` | The file's replication; 0 for directories and symlinks; 1 for erasure-coded files. |
| `block_size` | A file's preferred block size; 0 otherwise. |
| `file_id` | The inode ID. |
| `children` | Directories only: the child count. |
| `symlink` | Symlinks only: the target. |
| `flags` | When non-empty: any of `acl`, `ec`, `enc`, `snapshottable` (from the NameNode's list of snapshottable directories, not a file status's `snapshotEnabled`, which is true for `/`). |

### `oiv-delimited.tsv`

A header, then one tab-separated line per path the root reaches, the root first:
`Path Replication ModificationTime AccessTime PreferredBlockSize BlocksCount FileSize NSQUOTA DSQUOTA Permission UserName GroupName`.
It is lossy: times are minutes in the JVM's zone (UTC), a path with `"`, CR or newline is quoted
with a newline written as `%x0A`, a path with a tab is not quoted (parse the last 11 fields from
the right), a symlink looks like an empty file, and `Replication` is 0 for directories and
erasure-coded files. Snapshot-only paths are absent.

## Variants

| Variant | Settings | |
|---|---|---|
| `plain` | the base settings | no codec in the summary |
| `compressed` | `dfs.image.compress=true` (zlib), `dfs.ls.limit=7` | the live walk lists each directory in pages of 7 |
| `parallel` | `dfs.image.parallel.load=true`, `.target.sections=6`, `.inode.threshold=10`, `.threads=2` | `INODE_SUB`, `INODE_DIR_SUB` and `SNAPSHOT_DIFF_SUB` entries in the summary (the real threshold is 1,000,000 inodes) |
| `ec` | 3 DataNodes, policy `XOR-2-1-1024k` on `/ec` | erasure-coded files |
| `unsupported-codec` | `dfs.image.compress=true`, `dfs.image.compression.codec=...SnappyCodec` | no oracles |

## Namespace and expected outcomes

The same builder runs for every variant except `unsupported-codec`. Paths are live paths unless said otherwise.

| Case | Paths | Expected, in both oracles |
|---|---|---|
| empty directories | `/empty`, `/empty-parent`, `/empty-parent/empty-child`, `/empty-parent/empty-child/leaf` | Listed; `/empty` and the `leaf` have `children` 0, the two parents 1. |
| deep | `/deep/d01/d02/.../d35/leaf.txt` | 35 directories, then a 10-byte file. |
| wide | `/wide/f00001` ... `/wide/f00500` | 500 zero-length files in one directory. Hadoop writes all children of a directory into one `DirEntry` of the `INODE_DIR` section, however many: one entry of 500 children here, and 30000 children in one entry (about 90 KB at 3 bytes an id) in a separate probe. At `WIDE=500` the entry is about 1.5 KB; it passes 64 KiB at roughly 20000 children (`WIDE=25000`, not checked in). |
| names | `/names/*` and `/names/a/{b,x}`, `/names/part/x` | See below. |
| name directories | `/ndir/<name>/f` and `/ndir/<name>/sub/g` for each directory name below | Every directory has a file and a subdirectory with a file; paths sort by the bytes of the whole path, so `/ndir/a-b/f` < `/ndir/a.b/f` < `/ndir/a/f` < `/ndir/a0/f`. |
| long names | `/long/xxx.../f` (255 `x`), `/long/ééé.../f` (80 `é`, 160 bytes), `/long/path/aaa.../bbb.../.../leaf` | A 255-byte component (HDFS's limit), a 160-byte multi-byte one, and a directory path of 7946 bytes (7951 with the empty file `leaf`) made of 31 components of 255 bytes, under the 8000-byte limit. The file inside is made with the RPC client because the DataNode's HTTP front end cannot take a URL that long. |
| data | `/data/small.txt` 11 B; `/data/multi.bin` 2621440 B in 3 blocks (1 MiB, 1 MiB, 512 KiB); `/data/exact-block.bin` 1048576 B in 1 block; `/data/bs4k.bin` 10000 B in 3 blocks of 4096; `/data/empty.txt` | Lengths as stated; `BlocksCount` 3, 1, 3 in OIV. |
| replication | `/data/rep1.txt` 1, `rep2.txt` 2, `rep3.txt` 3, `setrep.txt` 2 (set after creation) | Replication as stated; the single DataNode never reaches 2 or 3 and nothing waits for it. |
| permissions | `/perm/alice` alice:eng 750; `/perm/bob` bob:ops 700; `/perm/carol` carol:eng 775; `/perm/tmp` 1777; `/perm/bob/secret.txt` mode 0; `/perm/carol/shared.txt` 777; `/perm/odd-owner.txt` owner `svc.user@EXAMPLE`, group `grp-with-dash`; `/perm/tmp/by-dave.txt` dave:users | As stated. Setuid and setgid do not exist (see rejected names). |
| quotas | `/quota/ns` (`-setQuota 1000`), `/quota/space` (`-setSpaceQuota 10g`) | Ordinary directories; OIV shows the quota in `NSQUOTA`/`DSQUOTA`, live does not. Lengths do not change. |
| ACL and xattr | `/acl` (default ACL and xattr `user.dirnote`), `/acl/with-acl.txt` (ACL for alice and eng, xattr `user.origin`), `/acl/inherits.txt` (inherited ACL) | Ordinary entries with `flags: ["acl"]`; OIV prints a `+` suffix. The ACL mask is in the group digit (`/acl/with-acl.txt` is `674` live, `-rw-rwxr--+` in OIV). xattrs are in neither oracle. |
| times | `/times/epoch-zero` (0, 0), `one-ms` (1, 1), `y1999-last-ms` (946684799999), `y2000-first-ms` (946684800001), `y2100` (4102444800123), `subminute` (mtime 1700000000123, atime 1700000059987), `atime-differs` (mtime 1700000000000, atime 1650000000000) | Exact milliseconds in `live-listing.jsonl`; OIV shows the minute. |
| symlinks | `/link/to-file` -> `/data/small.txt`, `/link/to-dir` -> `/deep`, `/link/dangling` -> `/does/not/exist` | `type` `SYMLINK`, mode 777, length 0; listing `/link/to-dir` must not produce `/link/to-dir/d01`. In OIV they look like empty files. |
| truncate | `/tr/block-boundary.bin` 2621440 -> 1048576, `/tr/mid-block.bin` 2621440 -> 1500000, `/trs/snapshotted.bin` 2621440 -> 1500000 with `s1` taken before | Live lengths 1048576, 1500000, 1500000. A mid-block truncate returns at once and the DataNode finishes it; the script waits until the file is closed again (60 s limit). |
| concat | `/cc/target` 3000 B, `/cc/src1` 2048 B, `/cc/src2` 1500 B (1 KiB blocks) | `/cc/target` is 6548 bytes; the sources are gone. |
| erasure coding (`ec` only) | `/ec/striped.bin` 2621440 B, `small.bin` 5 B, `empty.bin` 0 B, `exact-stripe.bin` 2097152 B, `sub/inherits.bin` 1500000 B | Logical lengths as stated, `flags` `ec`, `repl` 1 live and 0 in OIV. Lengths agree between the oracles. |
| under construction | the six files under "Open files" below, and `/uc/closed.log` | See below. |

### Snapshots

Snapshottable directories (`flags` `snapshottable`): `/snap`, `/snap2`, `/sc`, `/sm`, `/sm2`, `/sr`, `/sl`, `/snapuc`, `/trs` and `/sdeep/a/b/c/d/e/f/snapdir` (seven levels below `/sdeep`). No snapshot is ever listed; all outcomes below are the live ones, in both oracles.

`/snap` was given `s1`, `s2` and `s3` and then `s2` was deleted, so `s1` and `s3` remain. `/snap2` got `s1`, then `s2` after `created-after-s1.txt` and before the rename of `in-both.txt`, then `s1` was deleted, so `s2` remains.

| Event after `s1` | Path | Live |
|---|---|---|
| file deleted | `/snap/dir/deleted.txt` | Absent; exists only in `s1`. `/snap/dir/kept.txt` and `/snap/untouched.txt` stay. |
| file renamed in the snapshottable directory | `/snap/renamed-before.txt` -> `/snap/renamed-after.txt` | Only `renamed-after.txt`, once. |
| file renamed out | `/snap/moved-out.txt` -> `/outside/moved-out.txt` | Only `/outside/moved-out.txt`. |
| directory renamed, with children | `/snap/dirold/{c1.txt,sub/c2.txt}` -> `/snap/dirnew/...` | Only `/snap/dirnew`, `dirnew/c1.txt`, `dirnew/sub`, `dirnew/sub/c2.txt`. |
| file renamed across directories | `/snap/dir/xdir-mover.txt` -> `/snap/dir2/xdir-moved.txt` | Only the new path. |
| file appended | `/snap/modified.txt` 100 B -> 300 B | Live length 300 (the snapshot's 100 is not shown). |
| file renamed, then deleted | `/snap/ren-del.txt` | Absent under both names. |
| directory with children deleted | `/snap/gone-dir/{a.txt,b/c.txt}` | Absent. |
| created after `s1` / `s2` | `/snap/new-after-s1.txt`, `/snap/new-after-s2.txt` | Present. |
| oldest snapshot deleted | `/snap2/only-in-s1.txt` deleted, `in-both.txt` renamed to `in-both-renamed.txt` after `s2`, `created-after-s1.txt` created before `s2`, then `s1` deleted | `in-both-renamed.txt` and `created-after-s1.txt` only. |
| rename chain, all snapshots kept (`snap-chain`) | `/sc/a` -> `b` (`s2`) -> `c` (`s3`); `r` -> `r2` (`s2`) -> `r` (`s3`); directory `d` -> `d2` (`s2`) -> `d3` (`s3`) | `/sc/c`, `/sc/r`, `/sc/d3/leaf`, once each. |
| non-empty directory moved out, with a renamed child (`snap-moves`) | `/sm/out/{x.txt,sub/y.txt}`: `y.txt` -> `y2.txt`, then `/sm/out` -> `/moved/out` | `/moved/out/x.txt`, `/moved/out/sub/y2.txt`. |
| file and directory moved in from outside | `/src/f.txt` -> `/sm/in-f.txt` (renamed again to `in-f2.txt` after `s2`), `/src/d/c.txt` -> `/sm/in-d/c.txt` | `/sm/in-f2.txt`, `/sm/in-d/c.txt`; `/src` is empty. |
| moved between two snapshottable roots | `/sm/cross.txt`, `/sm/crossd/k.txt` -> `/sm2/...` | Only under `/sm2`; `/sm/keep.txt` and `/sm2/anchor.txt` stay. |
| name reused with another type (`snap-type-reuse`) | `/sr/f` file deleted, directory `/sr/f/child` created; `/sr/d/child` deleted with its directory, file `/sr/d` created | `/sr/f` DIRECTORY with `child`; `/sr/d` an 11-byte FILE. |
| symlinks in a snapshottable directory (`snap-symlinks`) | `/sl/ln1` renamed to `ln1-renamed`, `/sl/ln2` deleted | Only the SYMLINK `/sl/ln1-renamed`. |
| deep snapshottable directory (`snap-deep`) | `.../snapdir/f1` renamed, `f2` deleted, `f3` created | `f1-renamed`, `f3`, `sub/g`. |
| truncate of a snapshotted file | `/trs/snapshotted.bin` | 1500000 bytes; the snapshot's 2621440 is not shown. |

These produce `INodeReferenceSection` entries and `SNAPSHOT_DIFF` entries with `deletedInode`, `deletedInoderef` and `created` lists. OIV Delimited prints none of the historical paths. A consumer that resolves references must return exactly the live set in `live-listing.jsonl`.

### Names

Files in `/names` unless marked: dirs `a`, `part`; files `a-b`, `a.b`, `a0`, `part-001`, `part.txt`, `z`, `Z`, `_x`, `.hidden`, `~t`, `=eq`, `@at`, `&amp`, `a<b`, `a>b`, `a|b`, `$dollar`, `caret^`, `hash#x`, `semi;x`, `q"uote`, `ap'os`, `back\slash`, `*star`, `?q`, `[br]`, `{cb}`, `pct%41`, `100%`, `%2F`, `plus+x`, `a b+c`, `sp ace`, ` lead` (leading space), `trail ` (trailing space), `...`, `..x`, `.snapx`, `dir-ish.d`, `é` (U+00E9, UTF-8 `C3 A9`), `é` (U+0065 U+0301, a different name from the previous), `ÿ`, `日本`, `😀` (`F0 9F 98 80`), `ｘ` (U+FF58, `EF BD 98`), U+E000 (`EE 80 80`), U+FFFD (`EF BF BD`), `\x01ctl`, `\x7fdel`, `tab<TAB>here`, `nl<LF>here`, `cr<CR>here`, `mixed<TAB><LF>\x`.

The directories of `/ndir` (each with `f` and `sub/g`): `a`, `a-b`, `a.b`, `a0`, `é` (U+00E9), `日本`, `😀`, U+E000, `sp ace`, `pct%41`, `100%`, `\x01ctl`, `tab<TAB>here`, `nl<LF>here`.

In UTF-8 byte order, `日本` < U+E000 < `ｘ` < U+FFFD < `😀`; in UTF-16 or Java `String` order the emoji sorts before U+E000, `ｘ` and U+FFFD. Signed-byte comparison puts every name beginning with a byte of 0x80 or more before the ASCII names. As names, `a` < `a-b` < `a.b` < `a0`; with `/` in the key, `a-b` (0x2D) and `a.b` (0x2E) sort before the children of `a` (`a/b`, 0x2F), and `a0` (0x30) after them: in `/ndir` that is `a-b/f` < `a.b/f` < `a/f` < `a0/f`, with whole subtrees in between. `part` (directory) and `part-001`, `part.txt` share a prefix.

What HDFS refused (`rejected_names` in `meta.json`, with the messages):

- `:` anywhere in a name, `.` or `..` as a path component, and `//` inside a path: `InvalidPathException: Invalid path name`. (The `hdfs dfs` client fails earlier on `:` with `URISyntaxException`, and normalizes `//`.)
- `.snapshot` as a name: `".snapshot" is a reserved name`. `.reserved` at the root: `File name ".reserved" is reserved`.
- A name that is not UTF-8: not refused but not stored. WebHDFS `%FF` is decoded with replacement and the directory `/rejects/bad�` (`EF BF BD`) is created. Names are Java strings in the NameNode, so a stored name is always valid UTF-8 (a lone surrogate was not tried).
- A symlink with a relative target through WebHDFS (`destination ... is not an absolute path`).
- Setgid or setuid: WebHDFS refuses `2775` (`permission = 2775 > 1777`), the CLI refuses a 4-digit mode whose first digit is not 0 or 1. Only the sticky bit exists.
- Symlinks are off in Hadoop 3 (`UnsupportedOperationException: Symlinks not supported`, from `FileSystem.areSymlinksEnabled()` inside the NameNode). The script enables them with a Byteman rule shipped in the image, only for the NameNode process.

`/rejects` also holds the probe that succeeded: `/rejects/bad�`.

### Open files (under construction)

Each is held open by an `hdfs dfs -appendToFile -` client that writes its bytes and then keeps its
stdin open, across `-safemode enter` and `-saveNamespace`; HDFS lets the stream stay open and saves
the file as under construction. The script waits until the NameNode shows each file open with the
expected number of blocks (a block is allocated as the client writes, not at create), checks it
again after the renames, and records the blocks OIV shows for it in `meta.json` (`oiv_blocks`).

| File | Client wrote | Live length | OIV `FileSize` | OIV `BlocksCount` |
|---|---:|---:|---:|---:|
| `/uc/open.log`, new, written past the block size | 1572864 | 1048576 | 1048576 | 2 |
| `/uc/open-small.log`, new, less than a block | 100000 | 0 | 0 | 1 |
| `/uc/append-open.log`, closed with 200000 B, then appended to | 100000 | 200000 | 200000 | 1 |
| `/snapuc/open-snap.log`, closed with 100000 B, `s1` taken, then appended to | 100000 | 100000 | 100000 | 1 |
| `/uc/renamed-open.log`, created as `/uc/rename-src.log`, renamed while open | 100000 | 0 | 0 | 1 |
| `/uc/dir-renamed/open-in-dir.log`, created in `/uc/dir-src`, which was renamed while the file was open | 100000 | 0 | 0 | 1 |

Both oracles report only the bytes of the blocks the NameNode has committed; the open last block
is in the image with `numBytes` 0 (new files) or its old length (appended files) and counts toward
`BlocksCount`. The bytes the client appended are in neither oracle. The oracles agree for all six.
The image records the path at checkpoint: the renamed file and the file in the renamed directory
are under their new paths.

### Times

`dfs.namenode.accesstime.precision` is 3600000 ms (one hour) by default. HDFS sets a file's access time to the time it is created and only updates it on a read that is more than an hour newer; the
harness reads no file content, so `atime_ms` equals the creation time except under `/times`.
Directories have `atime_ms` 0. Directory modification times are whatever the build left, so they
differ from run to run.

## Not exercised

- Encryption zones (`enc`): need a key provider; `flags` never contains `enc`.
- Erasure-coding policy overrides on subdirectories and custom EC policies: only the built-in `XOR-2-1-1024k` on `/ec`.
- Storage policies and storage-type quotas: not part of the listing schema.
- Sparse or above-2^32 inode ids: every variant starts from a fresh NameNode, so ids are dense from 16385; synthetic images cover large ids.
- Other image codecs than zlib (`compressed`) and Snappy (`unsupported-codec`): LZ4 is not loadable in this image, Zstandard, bzip2 and gzip were not tried.
- A truncate still in block recovery, or a concat of snapshotted files, at the checkpoint.

## Provenance and contents

The image contains only what the throwaway cluster generated: owner `hadoop` (the container's
user) and the made-up users above, a random cluster id and block pool id, the container's private
Docker address `172.18.0.2` in `VERSION`'s block pool id and in the open files' client machine
field, and `DFSClient_NONMAPREDUCE_...` client names. The `SECRET_MANAGER` section is 9 bytes
(security is off, so there are no delegation keys or tokens) and `CACHE_MANAGER` is 7 bytes. No
host name, user or path of the machine that generated it is in the files.

Per variant the live listing has 814 paths in `plain`, `compressed` and `parallel` and 821 in `ec`
(the root included); the sum of lengths is 9384539 (15603136 for `ec`).
