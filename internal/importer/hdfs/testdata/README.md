# HDFS test fixtures

Real NameNode checkpoints ("fsimage" files) and two independent listings of the same namespace,
produced by [`scripts/ci/hdfs-local.sh`](../../../../scripts/ci/hdfs-local.sh) against a throwaway
single-node Hadoop in Docker. Nothing here was written by hand or by Swath.

- Hadoop 3.4.3 (`apache/hadoop:3.4.3`, the newest 3.4.x on Docker Hub, linux/amd64), pinned as
  `apache/hadoop@sha256:127774dadab40ce84df7ac668a7a8c99945688b3fe336f1388f4477ca33e1529`.
- fsimage layout version -67, on-disk image format version 1, magic `HDFSIMG1`.
- Each variant is a fresh cluster, so cluster ids, inode ids, transaction ids and every timestamp
  differ between variants and between regenerations. The namespace (names, sizes, owners, modes)
  does not, except that `ec` adds `/ec`.

To regenerate (about 50 s per variant, 3 minutes for all four; needs Docker, `jq`, `sha256sum`):

```sh
WIDE=500 scripts/ci/hdfs-local.sh internal/source/hdfs/testdata/emulator
rm internal/source/hdfs/testdata/emulator/*/oiv.xml   # produced too, but ~215 KB each: not checked in
```

`WIDE` is the number of zero-length files in `/wide`; the script's default is 3000 (about 2 MB
per variant), these fixtures use 500. Regenerating replaces every fixture, so the tests must
derive their expectations from the files, not from the numbers in this document.

## Layout

`emulator/VARIANT/` for `plain`, `compressed`, `parallel`, `ec`:

| File | What it is |
|---|---|
| `fsimage` | The newest `fsimage_N` of the NameNode's `current/` directory after `hdfs dfsadmin -saveNamespace`, byte for byte (its `.md5` was checked). |
| `VERSION` | The storage `VERSION` file of that directory: `namespaceID`, `clusterID`, `blockpoolID`, `cTime`, `layoutVersion`. It carries no transaction id. Its first line is a comment with the time the NameNode wrote it, second resolution, UTC. |
| `oiv-delimited.tsv` | `hdfs oiv -p Delimited` of exactly that `fsimage`. Oracle 1. |
| `live-listing.jsonl` | An enumeration of the live NameNode through WebHDFS at the same quiesced state. Oracle 2. Despite the extension it is JSON Lines (below). |
| `meta.json` | Provenance, the image's own section table, counts and the case report (below). |
| `oiv.xml` | `hdfs oiv -p XML` of the image. Produced by the script, not checked in. |

### `live-listing.jsonl`

UTF-8, one JSON object per line, no header, `\n` line ends. The first record is the root, the
rest are sorted by the UTF-8 bytes of `path`. Names with tab, newline, CR, quotes or control
characters cannot break a record because JSON escapes them. Keys:

| Key | Meaning |
|---|---|
| `path` | Absolute path; `/` for the root; no trailing slash otherwise. |
| `type` | `FILE`, `DIRECTORY` or `SYMLINK`. |
| `length` | Logical length in bytes: the sum of the block lengths; 0 for directories and symlinks. |
| `mtime_ms`, `atime_ms` | Milliseconds since the Unix epoch. No zone is involved. |
| `perm` | Octal string as WebHDFS prints it: `755`, `1777` (sticky), `0`. Only the sticky bit exists above the nine mode bits. With an ACL, the group digit is the ACL mask. |
| `owner`, `group` | Strings, possibly odd (`svc.user@EXAMPLE`). |
| `repl` | 0 for directories and symlinks; the file's replication; 1 for erasure-coded files (`oiv-delimited.tsv` says 0 for those). |
| `block_size` | Preferred block size of a file; 0 otherwise. |
| `file_id` | The inode id. |
| `children` | Child count, directories only. |
| `symlink` | Target string, symlinks only. |
| `flags` | When non-empty, any of `acl`, `ec`, `enc`, `snapshottable`. The root also reports `snapshottable`, which the harness did not set, so do not rely on that flag for the root. |

The walk is `GETFILESTATUS /` and then `LISTSTATUS` on each directory. A symlink is never
followed and `.snapshot` is never entered, so a path that exists only in a snapshot cannot be in
this file. The root is a normal record with path `/`; `meta.json`'s counts exclude it.

### `oiv-delimited.tsv` (what OIV prints, and where it is lossy)

A header line, then one line per inode in the image, the root first:

```
Path  Replication  ModificationTime  AccessTime  PreferredBlockSize  BlocksCount  FileSize  NSQUOTA  DSQUOTA  Permission  UserName  GroupName
```

separated by a tab. The root is the row whose Path is `/`; `NSQUOTA` of the root is
9223372036854775807 and `DSQUOTA` -1. Facts, all observed in these files:

- Times are `yyyy-MM-dd HH:mm` in the JVM's zone (UTC in the container): **minute resolution, truncated**. A time of 0 prints `1970-01-01 00:00`. Never use these columns for times; use `live-listing.jsonl`. For directories `AccessTime` is always the epoch.
- Path quoting is CSV-like and partial. A path containing `"`, CR or newline is wrapped in double quotes with `"` doubled; a newline is **replaced** by the three characters `%x0A` (so it is not distinguishable from a real name containing `%x0A`); CR stays raw inside the quotes. A path containing a **tab is not quoted**, so the line has an extra field. Parse the last 11 fields from the right.
- `Permission` is `d` or `-` followed by `rwx` triplets (`t`/`T` for sticky), and a trailing `+` when there is an ACL. A symlink prints as `-rwxrwxrwx`, length 0, 0 blocks: **OIV Delimited cannot tell a symlink from an empty file**. The ACL mask replaces the group triplet, as in `live-listing.jsonl`.
- `FileSize` is the logical length, including for erasure-coded files. `BlocksCount` counts the last block of an open file.
- `Replication` is 0 for directories and for erasure-coded files.
- Snapshot-only paths are absent. A file renamed after a snapshot appears once, under its live name.

### `meta.json`

| Key | Meaning |
|---|---|
| `hadoop_version`, `image`, `variant`, `datanodes`, `settings` | What ran. `settings` are the variant's extra `hdfs-site.xml` properties. |
| `fsimage_name`, `fsimage_txid`, `seen_txid` | The image's original name, its number, and `current/seen_txid`. `fsimage_txid` is the last transaction in the image; `seen_txid` is one more. |
| `fsimage_sha256`, `fsimage_sections` | Hash of `fsimage`; the image's own `FileSummary`: `ondisk_version`, `layout_version`, `codec` (empty when uncompressed) and `sections` (`name`, `offset`, `length`). |
| `fsimage_mtime_ms` | `stat` of the image file on the NameNode, milliseconds. The same second as the first line of `VERSION`. |
| `fetchimage_matches` | Whether `hdfs dfsadmin -fetchImage` returned identical bytes (true in all four). |
| `last_written_txid_before`, `_after` | The NameNode's last transaction around the live walk. Equal: nothing changed between the save and the walk. One more than `fsimage_txid`. |
| `fetch_completed_at` | UTC ISO 8601, taken after the copy-out. |
| `counts` | `files`, `dirs` (excluding the root), `symlinks`, `total_length`, all per `live-listing.jsonl`. |
| `open_files` | Per file left under construction: `written_bytes` by the client, `live_length`, `oiv_length`, `oiv_blocks`. |
| `accesstime_precision_ms` | `dfs.namenode.accesstime.precision`, 3600000 (one hour) by default. |
| `rejected_names` | Names and values HDFS refused, with its message. |
| `cases` | One entry per special case: `status` (`done` or `not-possible`), `paths`, `expect` and sometimes `detail`. All are `done` in the checked-in fixtures. |

## Variants

| Variant | Settings | What proves it |
|---|---|---|
| `plain` | defaults, plus the namespace below | `fsimage_sections.codec` is empty; 11 sections. |
| `compressed` | `dfs.image.compress=true` (default codec, zlib) | `codec` is `org.apache.hadoop.io.compress.DefaultCodec`; the `INODE` section starts `78 9c` (zlib) where `plain` starts with a protobuf record length (`07 08 ...`). The image is 10.5 KB where `plain` is 39.7 KB. |
| `parallel` | `dfs.image.parallel.load=true`, `.target.sections=6`, `.inode.threshold=10`, `.threads=2` | The section table has 21 entries: 6 `INODE_SUB`, 2 `INODE_DIR_SUB` and 2 `SNAPSHOT_DIFF_SUB` besides the `INODE`, `INODE_DIR` and `SNAPSHOT_DIFF` sections. Without these settings (the 3.4.3 default `dfs.image.parallel.load=false`, threshold 1,000,000) an image of this size has no sub-sections. |
| `ec` | 3 DataNodes, policy `XOR-2-1-1024k` enabled | `/ec` holds files with the `ec` flag. |

## Namespace and expected outcomes

The same builder runs for every variant. Paths are live paths unless said otherwise.

| Case | Paths | Expected, in both oracles |
|---|---|---|
| empty directories | `/empty`, `/empty-parent/empty-child`, `/empty-parent/empty-child/leaf` | Listed; `/empty` and `/empty-parent/empty-child/leaf` have `children` 0, the two parents 1. |
| deep | `/deep/d01/d02/.../d35/leaf.txt` | 35 directories, then a 10-byte file. |
| wide | `/wide/f00001` ... `/wide/f00500` | 500 zero-length files in one directory. |
| names | `/names/*` and `/names/a/{b,x}`, `/names/part/x` | See below. |
| data | `/data/small.txt` 11 B; `/data/multi.bin` 2621440 B in 3 blocks (1 MiB, 1 MiB, 512 KiB); `/data/exact-block.bin` 1048576 B in 1 block; `/data/bs4k.bin` 10000 B in 3 blocks of 4096; `/data/empty.txt` | Lengths as stated; `BlocksCount` 3, 1, 3 in OIV. |
| replication | `/data/rep1.txt` 1, `rep2.txt` 2, `rep3.txt` 3, `setrep.txt` 2 (set after creation) | Replication as stated; the single DataNode never reaches 2 or 3 and nothing waits for it. |
| permissions | `/perm/alice` alice:eng 750; `/perm/bob` bob:ops 700; `/perm/carol` carol:eng 775; `/perm/tmp` 1777; `/perm/bob/secret.txt` mode 0; `/perm/carol/shared.txt` 777; `/perm/odd-owner.txt` owner `svc.user@EXAMPLE`, group `grp-with-dash`; `/perm/tmp/by-dave.txt` dave:users | As stated. Setuid and setgid do not exist (see rejected names). |
| quotas | `/quota/ns` (`-setQuota 1000`), `/quota/space` (`-setSpaceQuota 10g`) | Ordinary directories; OIV shows the quota in `NSQUOTA`/`DSQUOTA`, live does not. Lengths do not change. |
| ACL and xattr | `/acl` (default ACL and xattr `user.dirnote`), `/acl/with-acl.txt` (ACL for alice and eng, xattr `user.origin`), `/acl/inherits.txt` (inherited ACL) | Ordinary entries with `flags: ["acl"]`; OIV prints a `+` suffix. The ACL mask is in the group digit (`/acl/with-acl.txt` is `674` live, `-rw-rwxr--+` in OIV). xattrs are in neither oracle. |
| times | `/times/epoch-zero` (0, 0), `one-ms` (1, 1), `y1999-last-ms` (946684799999), `y2000-first-ms` (946684800001), `y2100` (4102444800123), `subminute` (mtime 1700000000123, atime 1700000059987), `atime-differs` (mtime 1700000000000, atime 1650000000000) | Exact milliseconds in `live-listing.jsonl`; OIV shows the minute. |
| symlinks | `/link/to-file` -> `/data/small.txt`, `/link/to-dir` -> `/deep`, `/link/dangling` -> `/does/not/exist` | `type` `SYMLINK`, mode 777, length 0; listing `/link/to-dir` must not produce `/link/to-dir/d01`. In OIV they look like empty files. |
| under construction | `/uc/open.log` (1572864 B written, 1 MiB reached the NameNode), `/uc/open-small.log` (100000 B written, less than a block), `/uc/closed.log` | See below. |
| erasure coding (`ec` only) | `/ec/striped.bin` 2621440 B, `small.bin` 5 B, `empty.bin` 0 B, `exact-stripe.bin` 2097152 B, `sub/inherits.bin` 1500000 B | Logical lengths as stated, `flags` `ec`, `repl` 1 live and 0 in OIV. Lengths agree between the oracles. |

### Snapshots

`/snap` and `/snap2` are snapshottable (`flags` `snapshottable`). `/snap` was given `s1`, `s2` and `s3` and then `s2` was deleted, so `s1` and `s3` remain. `/snap2` was given `s1` and `s2` and then `s1` was deleted, so `s2` remains. Live outcomes:

| Event after `s1` | Path | Live |
|---|---|---|
| file deleted | `/snap/dir/deleted.txt` | Absent from both oracles; exists only in `s1`. `/snap/dir/kept.txt` stays. |
| file renamed in the snapshottable directory | `/snap/renamed-before.txt` -> `/snap/renamed-after.txt` | Only `renamed-after.txt`, once. |
| file renamed out | `/snap/moved-out.txt` -> `/outside/moved-out.txt` | Only `/outside/moved-out.txt`. |
| directory renamed, with children | `/snap/dirold/{c1.txt,sub/c2.txt}` -> `/snap/dirnew/...` | Only `/snap/dirnew`, `dirnew/c1.txt`, `dirnew/sub`, `dirnew/sub/c2.txt`. |
| file renamed across directories | `/snap/dir/xdir-mover.txt` -> `/snap/dir2/xdir-moved.txt` | Only the new path. |
| file appended | `/snap/modified.txt` 100 B -> 300 B | Live length 300 (the snapshot's 100 is not shown). |
| file renamed, then deleted | `/snap/ren-del.txt` | Absent under both names. |
| directory with children deleted | `/snap/gone-dir/{a.txt,b/c.txt}` | Absent. |
| created after `s1` / `s2` | `/snap/new-after-s1.txt`, `/snap/new-after-s2.txt` | Present. |
| oldest snapshot deleted | `/snap2/only-in-s1.txt` deleted, `in-both.txt` renamed to `in-both-renamed.txt`, `created-after-s1.txt` created, then `s1` deleted | `in-both-renamed.txt` and `created-after-s1.txt` only. |

These produce `INodeReferenceSection` entries (WithName and DstReference, 11 `<ref>` elements in each variant's `oiv.xml`) and `SNAPSHOT_DIFF` entries with `deletedInode`, `deletedInoderef` and `created`
lists. OIV Delimited prints none of the historical paths. A consumer that resolves references must
return exactly the live set in `live-listing.jsonl`.

### Names

All are files in `/names` unless marked: dirs `a`, `part`; files `a-b`, `a.b`, `a0`, `part-001`, `part.txt`, `z`, `Z`, `_x`, `.hidden`, `~t`, `=eq`, `@at`, `&amp`, `a<b`, `a>b`, `a|b`, `$dollar`, `caret^`, `hash#x`, `semi;x`, `q"uote`, `ap'os`, `back\slash`, `*star`, `?q`, `[br]`, `{cb}`, `pct%41`, `100%`, `%2F`, `plus+x`, `a b+c`, `sp ace`, ` lead` (leading space), `trail ` (trailing space), `...`, `..x`, `.snapx`, `dir-ish.d`, `é` (UTF-8 `C3 A9`), `é` (e plus combining acute, a different name from the previous), `ÿ`, `日本`, `😀` (`F0 9F 98 80`), `ｘ` (`EF BD 98`), `` (`EE 80 80`), `�` (`EF BF BD`), `\x01ctl`, `\x7fdel`, `tab<TAB>here`, `nl<LF>here`, `cr<CR>here`, `mixed<TAB><LF>\x`.

In UTF-8 byte order, `日本` < `` < `ｘ` < `�` < `😀`; in UTF-16 or Java `String` order the emoji sorts before ``, `ｘ` and `�`. Signed-byte comparison puts every name beginning with a byte of 0x80 or more before the ASCII names. As names, `a` (directory) < `a-b` < `a.b` < `a0`; with `/` in the key, `a-b` (0x2D) and `a.b` (0x2E) sort before the children of `a` (`a/b`, 0x2F), and `a0` (0x30) after them. `part` (directory) and `part-001`, `part.txt` share a prefix.

What HDFS refused (`rejected_names` in `meta.json`, with the messages):

- `:` anywhere in a name, `.` or `..` as a path component, and `//` inside a path: `InvalidPathException: Invalid path name`. (The `hdfs dfs` client fails earlier on `:` with `URISyntaxException`, and normalizes `//`.)
- `.snapshot` as a name: `".snapshot" is a reserved name`. `.reserved` at the root: `File name ".reserved" is reserved`.
- A name that is not UTF-8: not refused but not stored. WebHDFS `%FF` is decoded with replacement and the directory `/rejects/bad�` (`EF BF BD`) is created. Names are Java strings in the NameNode, so a stored name is always valid UTF-8 (a lone surrogate was not tried).
- A symlink with a relative target through WebHDFS (`destination ... is not an absolute path`).
- Setgid or setuid: WebHDFS refuses `2775` (`permission = 2775 > 1777`), the CLI refuses a 4-digit mode whose first digit is not 0 or 1. Only the sticky bit exists.
- Symlinks are off in Hadoop 3 (`UnsupportedOperationException: Symlinks not supported`, from `FileSystem.areSymlinksEnabled()` inside the NameNode). The script enables them with a Byteman rule shipped in the image, only for the NameNode process.

`/rejects` also holds the probes that succeeded: `/rejects/bad�`.

### Open files (under construction)

`/uc/open.log` and `/uc/open-small.log` are held open by `hdfs dfs -appendToFile -` clients whose
stdin never closes, across `-safemode enter` and `-saveNamespace`. HDFS lets the existing
streams stay open and saves them as `FILES_UNDERCONSTRUCTION`. In these runs:

| File | Client wrote | Live length | OIV `FileSize` | OIV `BlocksCount` |
|---|---:|---:|---:|---:|
| `/uc/open.log` | 1572864 | 1048576 | 1048576 | 2 |
| `/uc/open-small.log` | 100000 | 0 | 0 | 1 |

Both oracles report only the bytes of the blocks the NameNode has committed; the open last block
is in the image with `numBytes` 0 and counts toward `BlocksCount`. There was no discrepancy
between the oracles for these files; both differ from what the client wrote. The first block of
`open.log` is complete only because the client wrote past the 1 MiB block size.

### Times

`dfs.namenode.accesstime.precision` is 3600000 ms (one hour) by default. HDFS sets a file's access time to the time it is created and only updates it on a read that is more than an hour newer; the
harness reads no file content, so `atime_ms` equals the creation time except under `/times`.
Directories have `atime_ms` 0. Directory modification times are whatever the build left, so they
differ from run to run.

## Provenance and contents

The image contains only what the throwaway cluster generated: owner `hadoop` (the container's
user) and the made-up users above, a random cluster id and block pool id, the container's private
Docker address `172.18.0.2` in `VERSION`'s block pool id and in the two open files' client
machine field, and `DFSClient_NONMAPREDUCE_...` client names. The `SECRET_MANAGER` section is
9 bytes (security is off, so there are no delegation keys or tokens) and `CACHE_MANAGER` is 7
bytes. No host name, user or path of the machine that generated it is in the files; the
checker looked for the host's name and home directory.

The two oracles agree: for each variant the set of paths is identical (667 in `plain`,
`compressed` and `parallel`, 674 in `ec`, both counting the root), and for every common path the
kind (OIV cannot see symlinks), logical length, replication (except `ec`'s 5 files), owner, group,
permission, ACL suffix, preferred block size and the minute of the modification and access times
match; the sum of lengths is 5029230 (11247827 for `ec`).
