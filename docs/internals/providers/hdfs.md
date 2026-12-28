# HDFS (`internal/source/hdfs`)

`hdfs://NAMESERVICE[/path]` lists a directory of a live namespace over WebHDFS. The [user page](../../sources/hdfs.md) says
what a user sees. This page says why it is built so.

The package owns the schema of an HDFS namespace, `swath/hdfs-entries/v1` (`Schema`, `Entry`), with the bounds of a
path (`MaxPathBytes`) and a key (`MaxKey`) and the form of the source (`Root`, `ValidNameservice`). The importer of
NameNode images uses them, so that a NameNode's listing and an import of one directory differ in `block_count` alone
(`TestHDFSDatasetIsTheImports` in `cli`). Through HttpFS `link_target` differs too (below).

## Transport

The client is `objhttp` over `net/http` (`webhdfs.go`), with no Hadoop library. It sends two requests:
`LISTSTATUS_BATCH`, a page of a directory after a name (`startAfter`, in that spelling: a NameNode ignores its case,
HttpFS does not), and `GETFILESTATUS`, for a name with U+FFFD (below).

| | WebHDFS, as built | `github.com/colinmarc/hdfs/v2` (native RPC) |
|---|---|---|
| Retries, limiter, rate cap, watchdog, counters | `objhttp`'s, as every store has | its own; ours would have to be built around it |
| Added to the binary | nothing | 4.7 MB |
| Names that are not UTF-8 | cannot be carried: refused | exact bytes |
| Kerberos | a delegation token the user gets | through `gokrb5` |
| Reaches | NameNode HTTP(S) and HttpFS gateways | the NameNode's RPC port |

SPNEGO through `github.com/jcmturner/gokrb5/v8` (Apache-2.0, pure Go) would add about 1 MB, six modules and an
estimated 150 lines. It is left out: its last release is of February 2023, it reads ticket caches in files only, and
nothing here can test it without a KDC.

## Requests and failures

- **Failure class.** A `RemoteException`'s name decides before the status does: a NameNode sends most exceptions with
  403 and HttpFS with 500. A `StandbyException` is transient. A 200 without `remainingEntries` or the array of entries
  is no page (`ErrSyntax`), never an empty directory. An error names only the exceptions in `exceptionNames`.
- **Failover.** All requests go to one NameNode, `client.active`. A standby's or an observer's refusal, or a transport
  failure, moves it to the next address, once however many requests saw it, and the retry goes there. `hdfs.failovers`
  and `hdfs.standby_answers` count them.
- **Credentials.** The token and `user.name` are query parameters, as WebHDFS wants them. No error holds a request's
  URL or a server's message; the request log shows only the parameters it knows. Redirects are not followed, and a
  `Location` is dropped before `net/http` can quote it. A token needs `https` at every address, with no way around it.
- **Bounds.** A NameNode's answer is untrusted: at most 64 MiB, names, owners, groups and link targets of at most
  24,000 bytes, keys of at most 64 KiB. A name that is empty, `.` or `..`, or holds `/` or NUL, stops the run
  (`protocol`). So does a status without a field its row needs, and a page that does not start after the name it was
  asked for, in the NameNode's order.

## The walk

The walk is [`tree.Delimited`](../tree-sources.md#token-only-delimited-folders), its folders the directories, with rows of
their own (`FolderPage.Dirs`). It sorts each directory, as no server's order is ours: a NameNode compares names as
signed bytes, HttpFS as UTF-16.

- **A directory that cannot be listed** (`AccessControlException`) is skipped (`DelimitedOptions.Skip`), reported to the
  run (`source.Unreader`) and counted in `hdfs.unreadable_dirs`, as the local provider does. In a namespace of many
  owners, stopping would make most listings impossible. Refused at the root, the run fails.
- **A directory gone when it is read**, or now a file or a link, is counted in `hdfs.vanished_dirs`, and the listing stays
  complete.
- **U+FFFD.** WebHDFS writes it for bytes that are not UTF-8. `checkName` asks for the status of such a name: if the
  spelling finds the same file ID the name is real. `hdfs.name_checks` counts them. If not, the key would name nothing, and the run stops
  (`unsupported`).
- **Links through HttpFS.** It writes the last name of a link's target only. With link resolution on, which
  Hadoop 3.4.1 turns off, it also follows a link in the path, and `GETFILESTATUS` says `DIRECTORY`, so a check of the root
  would find nothing.
- **Resume** is the [folder walk's](../tree-sources.md#resume-of-a-delimited-walk). A resume does not visit a directory
  before the last saved key, so the journal's part records carry the ones among them that could not be read
  ([durability](../durability.md#places-that-could-not-be-read)). The run's identity has the NameNodes' addresses, as a
  gateway's rows differ from a NameNode's, and not the user (`TestHDFSDatasetResumes`, `TestHDFSResume`).

`source/hdfs` registers HDFS in `source.Protocols` as listing-only (`Capabilities{List: true, Live: false, Refresh: false}`) for option decoding (`source.DecodeOptionValues`) and `command.ListOptions.Connection`. Live `source.Open`, `source.RequestURL` and targeted refresh remain unsupported (`listing.ErrUnsupported`): refreshing one directory of a namespace needs its block pool, which WebHDFS does not state.

## Counters

The report has the HTTP client's counters, the [folder walk's](../counters.md#the-s3-folder-walk---s3-listing-tree) and the
five `hdfs.*` counters named above, each with its unit and help (`ownCounters`).

## Tests

`hdfstest` fakes a namespace's NameNodes over HTTP, with the paging, the order and the exceptions of Hadoop 3.4. A
test's `Fault` answers a request itself or changes the namespace first.
