# HDFS

Swath lists a live HDFS namespace through WebHDFS, the NameNode's HTTP interface, or
[imports a NameNode image](../commands/swath-import-hdfs-fsimage.md) with no cluster contact.
Both produce the same rows (schema `swath/hdfs-entries/v1`) and the same source,
`hdfs://NAMESERVICE[/path]`. Live HDFS listing is new and not in a release yet.

<a id="live-listing"></a>

## The smallest command

Give the HTTP address of every NameNode of the nameservice. Replace `mycluster`, the
addresses and `data/` with your own:

<!-- hdfs-prefix:begin -->
```sh
swath list hdfs://mycluster/data/ --hdfs-namenode http://nn1.example.com:9870 --hdfs-namenode http://nn2.example.com:9870 -o inventory
```
<!-- hdfs-prefix:end -->

The command saves sorted Parquet in a new local directory, `inventory`: a row for every
file, directory and symlink below `/data`, but none for `/data` itself. Omit the path to
list the whole namespace, or omit `-o inventory` to print rows. Look for the `complete` verdict.

The nameservice is a label for the dataset: letters, digits, `.`, `-`, `_` and `:`.
Swath never resolves it. The path is literal UTF-8 and names a directory, with or without
a trailing slash. A missing path stops the run (`not_found`); a file, a `.snapshot` path
or a `/.reserved` path is refused.

## Authentication and permissions

Swath uses simple authentication: each request carries `user.name`. It is `--hdfs-user`,
else `HADOOP_USER_NAME`, else the user running Swath, as the `hadoop` command does.
Kerberos (SPNEGO) and delegation tokens are not supported. The user needs read and execute
permission on every directory in scope. A refused directory stops the run (`access_denied`)
rather than leaving a gap.

Use `https://` addresses for a NameNode serving HTTPS. `--ca-bundle` and `--no-verify-ssl`
apply as on the object stores.

## High availability and observers

At the start Swath asks each NameNode's `/jmx` page for its role and block pool. It refuses
NameNodes of different block pools, and reads from the active one (else the first
observer). A standby answer sends Swath to the next address. When no NameNode answers
`/jmx`, Swath warns (`namenodes_unread`) and lists through the addresses in order.

To keep reads off the active NameNode, give an observer's address alone: Swath lists through
it, as of its state, which can lag the active NameNode's (WebHDFS has no `msync`). A standby
alone, or NameNodes that all say they are standby, are refused (`unsupported`).

## What it costs the NameNode

Each directory costs one `LISTSTATUS_BATCH` request per page of `dfs.ls.limit` entries
(1,000 by default), and an empty directory still costs one. The start adds one `/jmx`
request per NameNode and one `GETFILESTATUS` for the root. A namespace of 10 million
entries in 500,000 directories needs at least 500,000 requests. Every request is a
NameNode RPC under its namespace read lock.

For a production namespace:

- Keep the default four `--workers`, or lower it. More workers rarely help the NameNode.
- Cap the rate with `--request-rate`, for example `--request-rate 50`, and run off-peak.
- Where the cluster has observers, give one observer's address alone, to keep reads off the active NameNode.
- Watch the NameNode's RPC queue time during the first run.

`LISTSTATUS_BATCH` needs Hadoop 2.8 or later; an older NameNode is refused (`unsupported`).

## Rows

Rows match an image import's, except `blocks`, which WebHDFS does not report: it is null.
Sizes, replication, times, permissions, owners, groups and symlink targets come from the
NameNode. Erasure-coded files have no replication value. Open files are listed with the
length the NameNode reports.

## Limits and known differences

- Swath reads each directory whole and sorts it by raw UTF-8 bytes. One directory may stage
  up to 256 MiB of entries and names, and the directories being read 512 MiB together.
  Exceeding either stops the run with `folder_limit`; it never reports a truncated
  inventory as complete. A page larger than 32 MiB stops the run: lower `dfs.ls.limit`.
- A key longer than 64 KiB, which renaming a directory can leave, stops the run (`unsupported`).
- WebHDFS writes names as JSON strings. A name that is not valid UTF-8 reaches Swath with
  U+FFFD in place of its bytes. Swath checks every name holding U+FFFD with a `GETFILESTATUS`;
  a name that does not lead back to the listed inode stops the run (`unsupported`). Import an
  image for such a namespace: it keeps the exact bytes.
- The namespace may change during the walk. A directory deleted, or replaced by a file,
  before Swath reads it is counted in the metadata's `vanished_dirs`; what was read stands.
- Swath refuses `--anonymous`, `--endpoint-url`, `--all-versions`, `--storage-class`
  and `--seed-from`, and the key-range options of `swath diag list`.

## Resume

An interrupted dataset run keeps its published parts. Resume starts at the listing root,
skips directories wholly before the last saved key and rereads directories on the path to it.
Entries created at or before the last saved key since the first attempt are not listed.
See [Resume an interrupted run](../resume-and-refresh.md#resume-an-interrupted-run).

<a id="refresh"></a>

## Refresh one directory

From Go, a live listing or an import can have one directory listed again: open the
namespace with [`source/hdfs`](../go/object-stores.md#hdfs) and call `refresh.Prepare` with a
key such as `data/events/`, below the listing's own directory.
[Refresh rules](../go/refresh-rules.md#which-keys-change)

The dataset must record its block pool: a live listing does in `hdfs_namespace`, an import
from `--hdfs-version-file` or, as your assertion,
[`--hdfs-blockpool-id`](../commands/swath-import-hdfs-fsimage.md#option-hdfs-blockpool-id). A refresh is
refused (`refresh.ErrIncompatibleDataset`) without one, and when the NameNodes serve another
or do not say theirs. A prefix at or below a symbolic link is refused
(`refresh.ErrIncompleteWalk`): no read follows a link.

Refreshed rows have null `blocks`: a refreshed import mixes both kinds, and keeps its `origin`.

## Service evidence

The WebHDFS walk has run against Apache Hadoop 3.4.3 NameNodes in containers, where its rows
matched an import of the same namespace's image, and against fakes for failover, observer
and error answers; refreshes there restated an import's rows but for blocks. Not run: a
production cluster, Kerberos, a federated namespace. [How the HDFS listing works](../internals/providers/hdfs.md)
