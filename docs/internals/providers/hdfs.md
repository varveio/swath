# HDFS (`internal/source/hdfs`)

## Support and differences

`hdfs://NAMESERVICE[/path]` lists a live namespace through WebHDFS (`Open`), into the schema an image import
writes (`swath/hdfs-entries/v1`, [swath import hdfs-fsimage](../../commands/swath-import-hdfs-fsimage.md)). Both record the same
source: kind `hdfs`, container the nameservice, URI `Root(ns, prefix)`, and both validate the nameservice with
`ValidNameservice`, so a live listing and an import of the same namespace's directory name the same dataset
source. The live listing writes `blocks` null: WebHDFS reports no block list. User guide: [HDFS](../../sources/hdfs.md).

`ParseURL` takes the path literally (no percent-decoding), as UTF-8 names WebHDFS carries, and refuses an empty,
`.` or `..` component, any `.snapshot` and a leading `.reserved`. The path always names a directory: the key
prefix is "" or `a/b/`, there is no string-prefix scope, and `WithPrefix` narrows an anchored `--include` to its
directory only. `Open` refuses a root that is missing (`not_found`, 404) or not a directory, a symbolic link or a path through one included (`unsupported`).

Flags: `--hdfs-namenode URL` (repeatable, `http(s)://HOST:PORT` only, no user info, path or query; each once),
`--hdfs-user NAME` (default `HADOOP_USER_NAME`, else the OS user). The store group's
`--request-timeout`, `--request-rate`, `--ca-bundle` and `--no-verify-ssl` apply; `--anonymous`,
`--endpoint-url`, `--all-versions`, `--storage-class` and the key-range engine's flags are refused
(`internal/cli/hdfs.go`). Authentication is simple only (`user.name` on every request); Kerberos (SPNEGO) and
delegation tokens are not implemented.

## Provider implementation

**Client** (`internal/source/hdfs/webhdfs`): `GET /webhdfs/v1/PATH?op=LISTSTATUS_BATCH[&startAfter=NAME]` and
`op=GETFILESTATUS`, plus one `GET /jmx?qry=Hadoop:service=NameNode,name=NameNode*` per NameNode at open
(`Probe`, no retries) for `NameNodeStatus.State` and `NameNodeInfo`'s cluster ID, block pool ID and version. Every path and query byte outside `[A-Za-z0-9-._~]` (and `/` in a path) is
percent-encoded. Requests go through `objhttp.Do` (retries, admission, the shared tally), without redirects,
each body capped at 32 MiB (`MaxBodyBytes`); a page past it fails with a hint to lower `dfs.ls.limit`. A 200
whose JSON is not the expected envelope is `objhttp.ErrSyntax`, retried by the client and not requeued by the walk.

Answers map to `objhttp.Failure` by status and the `RemoteException`'s class (`responseFailure`): 429 and 503
throttle (with `Retry-After`, capped at the request timeout); other 5xx transient; `StandbyException`,
`ObserverRetryOnActiveException` and `RetriableException` (all 403) transient without a throttle signal, so
the limiter is not cut; 401, `SecurityException` and `AuthorizationException` are `auth`; `AccessControlException`
is `access_denied` and stops the run; a 400 naming the op (a NameNode before Hadoop 2.8) is `unsupported`;
404 `FileNotFoundException` is `webhdfs.ErrNotFound`.

**Routing.** Reads go to the first active NameNode `Probe` found, else to the first observer; with neither, they
stay where they were unless that NameNode answered standby, when they move to the first whose `/jmx` did not
answer. A later probe that no NameNode answers (`OpenListing`'s) so leaves reads where they are. A standby answer, an `ObserverRetryOnActiveException` or a failed
connection moves reads to the next address (`failover`, compare-and-swap so concurrent attempts move once), and
`objhttp.Do` retries there. There is no observer routing of its own: an observer given alone serves every read,
and NameNodes that all answer as standbys are refused at open (`unsupported`) rather than retried. NameNodes
that answer `/jmx` with different block pools are refused; none answering warns (`namenodes_unread`) and lists
without roles.

**Walk.** `folderLister` is a `tree.FolderLister` over `LISTSTATUS_BATCH`; the token is the page's last name,
sent as `startAfter`. Directories are returned in `FolderPage.Dirs` (rows of their own, emitted before their
subtree: [tree sources](../tree-sources.md#token-only-delimited-folders)), files and symlinks in `Objects`.
`Delimited` reads each directory whole and sorts it by unsigned bytes, with `ExactPrefixes` (the NameNode
compares names by bytes), `FolderBytes` 256 MiB and `StagingBytes` 512 MiB. The NameNode pages in Java's
signed byte order (`é` before `a`); each page must follow its `startAfter` in that order, or the run stops
(`protocol`, `hdfs.violations.order`), since a page out of order may have skipped names. A page without entries
that says some remain, and a name that is not one path component (empty, `.`, `..`, holding `/` or NUL), stop
the run too (`protocol`): the one would be asked again forever, the other would key a row outside its
directory or twice.

Changes during the walk: a directory answering 404 on any page, or a page answering a single file status
(the directory replaced by a file), ends with what was read (`hdfs.vanished_dirs`, `hdfs.replaced_dirs`),
reported as the coverage's `vanished_dirs`. The NameNode writes U+FFFD for name bytes that are not UTF-8,
indistinguishable from a real U+FFFD: each such name is checked with `GETFILESTATUS`, and a status that is not
the listed inode (by `fileId`) stops the run (`unsupported`); `hdfs.replacement_char_checks` counts them.

**Live store** (`live.go`, `walk.go`): `Live` implements `live.Store` and `live.Lister` over the same
`folderLister`, client and `entryOf`, so one directory is read in one place. `List` reads the directory whole
(`page`), bounded by `FolderBytes` as the walk charges a staged row (`tree.EntryBytes` and the row's strings), sorts it by bytes and serves the names after the token; `Lookup` is one
`GETFILESTATUS` (a key ending in `/` matches a directory only). The NameNode resolves no symbolic link for WebHDFS:
`GETFILESTATUS` and `LISTSTATUS_BATCH` at or through one answer 403 `UnresolvedPathException`
(`webhdfs.ErrUnresolvedLink`, measured on Hadoop 3.4.3), so a lookup then reads the link's own `GETFILELINKSTATUS`
(served by recent Hadoop 3 releases; an older NameNode leaves it unknown), and a key through a link is absent; a page of a link is `ErrNotDirectory` and a page through one `ErrNotFound`, as a lookup and `Walk` say (`webhdfs.Client.Stat`, shared); `Walk` emits the prefix's own entry, then walks
with the listing's engine. The public package `source/hdfs` wraps `Live` in `live.NewBucketSource` and registers
`hdfs` for `source.Open`.

**Refresh** (`OpenListing`): a refresh relists one directory of a dataset recorded by an import or a live
listing. `sameNamespace` refuses (`ErrNotAsListed`) another schema, source kind, nameservice or root; a block
pool missing on either side or different. The cluster ID is recorded for people, not compared: the block pool
already names the namespace and its cluster. The base's block pool comes from
`extensions.swath.hdfs_namespace` (written by a live listing from `/jmx` and kept unchanged by each refresh) or,
for an import, from `origin`. The refresh rule (`refresh/spans.go`) is chosen by
`reader.SchemaSpec.Tree`; an HDFS dataset scoped to a directory may be refreshed below it, a local one only whole
(local held listings key rows by a base the manifest does not record).

**Rows** (`entryOf`): times in milliseconds to the schema's microseconds, `atime` null at 0 and for
directories, mode `permission` octal masked to `0o1777`, owner and group interned, symlink size 0 with its
target, replication null for erasure-coded files.

**Identity, resume and report.** `Identity` is the source URI, the block pool and `listing=webhdfs`.
`Capabilities` declare resume; `Restart` is `Delimited.Restart`, and `Ended` makes a resume with nothing left
complete. `Report` claims the scope when every directory scheduled completed
(`tree.folders_completed` = 1 + folders + dirs − excluded); `Stats` records the user and the `/jmx` answers. Counters: [counters](../counters.md#hdfs-provider-internalsourcehdfs).

Not implemented: Kerberos, the `LISTSTATUS` fallback for pre-2.8 NameNodes, `msync` for observers
and spilling a directory past `FolderBytes`.

## Tests

`webhdfstest` is an in-process fake namespace with NameNodes in any role, signed-order paging, strict encoding
checks, symbolic links answered as a NameNode answers them, and fault injection. `TestList` counts the exact requests a walk makes per `dfs.ls.limit`;
`TestFailover`, `TestAnswers`, `TestReplacementChar`, `TestOrder`, `TestVanished`,
`TestListChanges`, `TestRestart`, `TestOpenRefusals`, `TestRouting`, `TestLoneNameNode`, `TestHostilePages`, `TestLiveCanceled`, `TestLiveProbeKeepsRouting`, `TestOpenListingCounters`, `TestNotUTF8Order`, `TestOpenCanceled`,
`TestReplacementCharSymlink`, `TestLivePages`, `TestLiveLookup`, `TestLiveWalk`, `TestLiveFolderBounds`, `TestLiveFolderRowBytes`, `TestOpenListing`,
and `TestEntriesOwnSize` cover the decisions above (`internal/source/hdfs`), and
`TestResponseFailure` the answer mapping (`webhdfs`). `TestHDFSEmulatorLive` (`internal/command`, run by the
HDFS emulator workflow with `SWATH_HDFS_WEBHDFS`) lists Apache Hadoop NameNodes in containers and compares every
row and column but `blocks` with an import of the same namespace's image; `TestHDFSEmulatorRefresh` refreshes a
directory of that import against the live NameNode, then refreshes the refreshed version, checks lookups at and
through symbolic links and refuses a refresh of one (and, with `SWATH_HDFS_WRITABLE`, refreshes after making a
directory). `TestPrepareHDFS`, `TestPrepareHDFSRefuses` and `TestPrepareHDFSTwice` (`refresh`) cover whole and
directory-scoped HDFS datasets and that a refresh keeps the recorded namespace.
