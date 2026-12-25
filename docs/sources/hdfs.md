# HDFS

Swath lists a directory of a live HDFS namespace through WebHDFS, the NameNode's HTTP
interface. Live HDFS listing is experimental and not in a release yet. To list a namespace
without contacting its cluster, [import a NameNode image](../commands/swath-import-hdfs-fsimage.md).

| | Live listing | [Image import](../commands/swath-import-hdfs-fsimage.md) |
|---|---|---|
| Needs | A user who can list the directories | The image, which only an HDFS administrator can fetch |
| Covers | The directory you name | The whole namespace, or one `--prefix` of it |
| Shows | Each directory when Swath reads it | One moment, as old as the image |
| Costs the NameNode | A request for each directory, and more for large ones | One download of the image |

Both write the same rows (`swath/hdfs-entries/v1`), but a live listing has no `block_count`.

## The smallest command

Give the web address of every NameNode of the nameservice. Replace the names with your own.

<!-- hdfs-prefix:begin -->
```sh
swath list hdfs://analytics/data/ --hdfs-namenode http://nn1.example.com:9870 --hdfs-namenode http://nn2.example.com:9870 -o inventory
```
<!-- hdfs-prefix:end -->

The command saves sorted Parquet in a new local directory, `inventory`: a row for every file,
directory and symlink below `/data`, and none for `/data` itself. Look for the `complete`
verdict. Omit the path to list the whole namespace, or omit `-o inventory` to print rows.

The nameservice, `analytics` here, is a label for the dataset. Swath never resolves it and
reads no Hadoop configuration. The path is literal, not percent-encoded, and always names a
directory, with or without its last slash. Keys are paths from the namespace's root, so they
start with `data/`.

## Authentication and permissions

Without Kerberos, Swath lists as the user `HADOOP_USER_NAME` names, or else as the user
running it. The NameNode takes the name on trust.

A cluster with Kerberos needs a delegation token in `HDFS_DELEGATION_TOKEN`. Swath does not
speak Kerberos itself. With a ticket from `kinit`, ask the NameNode for one with
`curl --negotiate -u : 'https://nn1.example.com:9871/webhdfs/v1/?op=GETDELEGATIONTOKEN'` and
copy the `urlString` of the answer. Swath sends a token over `https` only, and refuses to
start if any NameNode's address is `http`. It does not renew the token: a listing that
outlasts it stops with `auth`. Neither the token nor the user is in the logs, the report or
the dataset.

The user needs read and execute permission on each directory. A directory that refuses is
left out: its own row is listed, nothing below it is, the manifest names it under
`coverage.unread`, and the run ends `partial` with exit 3. If the directory you named refuses,
the run fails. [Unreadable entries](../results.md#coverage-and-unreadable-entries)

## Options for this source

- `--hdfs-namenode URL` is required, once for each NameNode. When one says it is a standby or
  does not answer, Swath asks the next. An observer NameNode or an HttpFS gateway works too.
- `--workers` is 4 by default. Every request takes the NameNode's time, so raise it with care.
- `--request-rate N` caps the requests per second.
- `--exclude 'tmp/**'` leaves the directory `tmp` unread. An `--include` does not: name the
  directory in the address instead.
- `--ca-bundle` trusts a private certificate authority. [Endpoints and TLS](../reference/store-connections.md#endpoints-and-tls)

## Writing a dataset

HDFS is a source only. [Write to a local directory or a bucket](README.md).

## Limits and known differences

- An interrupted listing starts over. `swath resume` refuses it.
- The namespace can change during the walk. A directory deleted before Swath reads it keeps its
  row, and the report counts it in `hdfs.vanished_dirs`. The listing is still complete.
- WebHDFS cannot carry a name that is not UTF-8. A listing that meets one stops with
  `unsupported`; an image import keeps the name's bytes.
- Symbolic links are listed, never followed. A path through one is refused.
- Through an HttpFS gateway, `link_target` holds only the last name of a link's target: `file` for
  `../x/file`. Use the NameNodes if you need targets. A gateway that resolves links, which
  Hadoop 3.4.1 turns off, lists the directory a link in the path leads to, under the path you gave.
- Swath holds a directory in memory to sort it, up to 512 MiB for one and 1 GiB for all being
  read. A larger one stops the run with `folder_limit`. A million entries fit when their paths
  are short.
- An HttpFS gateway sends each directory whole, in one answer, and Swath takes at most 64 MiB in
  one. A directory of more than some 200,000 entries therefore stops the run. Use the NameNodes.
- Paths over 65,536 bytes stop the run, as in an import.
- Hadoop 2.9 is the oldest version with the request Swath uses, `LISTSTATUS_BATCH`.
- `--anonymous`, `--endpoint-url`, `--all-versions`, `--storage-class` and `--seed-from` are
  refused.

## Service evidence

On 2026-12-25 a listing of a one-node Apache Hadoop 3.4.1 cluster, 1,266 entries in 433 pages
of at most 3, matched an import of the same namespace's image in every column but `block_count`.
Through the cluster's HttpFS gateway only `link_target` differed as well. A directory another user
may not list was reported.
Tests against a fake NameNode cover failover and delegation tokens. Kerberos clusters,
real failover, observers, federation and large namespaces have not been tried.
[How the listing works](../internals/providers/hdfs.md)
