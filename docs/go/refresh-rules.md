# Refresh and retention rules

Use these rules when replacing rows or retiring snapshots in a local dataset. The experimental `refresh` package owns source checks and publication. Your application owns source identity where it cannot be verified, retention and the lifetime of readers. [Prepare and verify a snapshot](refresh-a-prefix.md)

## Which keys change

| | Local or HDFS directory `a/b/` | Object-store prefix |
| --- | --- | --- |
| Request | Directory below the root, ending in slash, with no empty, dot or dot-dot name. [HDFS](../sources/hdfs.md#refresh): inside the listing's directory. | Nonempty UTF-8 key prefix, including partial names. Azure hierarchical namespaces require a directory key ending in slash. |
| Replaced | Exact key `a/b`, all keys starting with `a/b/`, plus exact keys `a` and `a/`. Restate both spellings for every ancestor below the root. Keep intervening names such as `a/b.txt`. | Every key beginning with the prefix, including the exact key. No ancestor, and no slashless spelling of a slash-ending prefix. |
| Absent | Proved missing at the requested directory name. Leave its range empty and restate the ancestors. | No matching key. On hierarchical Azure, a present empty directory has its own object row and is present. |
| Read windows | Look up each ancestor and the directory, then list its contents. Date each ancestor by its lookup and the requested directory by the whole read. | Date the range by the listing. On hierarchical Azure, look up the directory’s own row because the directory listing omits it. |

A malformed request is `listing.ErrInvalidRequest`; a source that supplies no refresh lister is `listing.ErrUnsupported`. Each local ancestor lookup starts from the held root, stays on its device and never follows symlinks. Each directory on that path is opened by name from its parent. An absent, nondirectory or unreachable ancestor, or a file or symlink at the prefix, fails with `refresh.ErrIncompleteWalk` before listing. Retry the read or choose a wider prefix if an ancestor disappeared. The listing reopens the directory from the root, so a replacement between lookup and listing can change what is read. On APFS and NTFS an alternate case or normalization spelling at the prefix can yield `Absent`, and at an ancestor it fails. See [stored names and platform limits](local-directories.md#look-up-one-entry).

## When replacement is refused

`refresh.ErrIncompleteWalk` means the read did not prove all the replacement rows. Retry or refresh a wider prefix. A failed or unfinished listing, unread place, unreconciled row count, stat failure, unopenable or off-device directory, or a missing collected symlink target prevents a replacement. A vanished entry between enumeration and stat is omitted as in a full listing. An object-store page with exhausted retries fails the listing.

`Request.AllowUnread` saves a read that located every place it could not read. The walked range records them, and nothing at or under one is proven. A nested mount is a place with reason `other_device`. Other failures above still refuse it. `Request.AllowOtherDevice` records only off-device directories, refusing any unread place before installing. [Partial refreshed ranges](../format/swath-metadata.md#partial-refreshed-ranges)

`refresh.ErrIncompatibleDataset` means the saved rows cannot be reproduced or a missing key would not prove deletion.

- Both sources require matching kind, recorded filters and exclusions, and recorded collected columns. An exclusion intersecting a restated key prevents refresh; the listing's own output is left out instead, and a prefix at or under it refused. When an exclusion contains U+FFFD, Swath treats every key beginning with the bytes before the first replacement character as potentially excluded. A new manifest exceeding default reader limits is refused.
- Local requires whole-root scope. The only allowed filter is the one-filesystem boundary. Refused metadata includes names-only everywhere, links tier outside Windows, statx outside Linux and columns unavailable from the held directory.
- Object stores require matching provider and bucket (Azure account and container), an unfiltered current-object schema and supported collected columns. Versions, generations and soft-deleted blobs are refused. A scoped listing must contain the entire requested prefix.
- Prior gaps or an early stop alone do not disqualify the base. A successful replacement proves only its restated ranges.
- If the saved local URI is an absolute path naming an existing directory, the held root must be that directory. A label or a vanished path cannot establish identity. Cloud endpoints are unrecorded: ensure yours serves the original store.

## How a preparation becomes durable

Operations use the opened dataset directory. Spill uses the resolved path, checked against that directory before use. Renaming the directory cannot redirect writes and can fail a preparation before listing or on spill. Windows prevents rename while the directory is held. Symlink or junction substitutions for `manifests` or `patches` are refused.

Parts at `patches/<sha256>.parquet` and manifests at `manifests/<sha256>.json` are named by their bytes. Swath syncs a temporary file, hard-links it without replacement and syncs the directory (flushes it on Windows), parts before manifest. An existing regular file with identical bytes is synced and reused. The dataset directory is synced as well. A conflicting file fails with `fs.ErrExist`. Two concurrent preparations both succeed and may share parts. Failed calls clean up their own temporary files and spill but can leave installed, unreferenced parts. A failed sync after linking a manifest can leave the complete manifest visible. A crash can leave temporary files and spill.

## Select, read or roll back

`Current` reads without following symlinks. Absent returns an empty string. Present requires a regular file containing 64 lowercase hex digits and LF (SNAPSHOT-2). Under the exclusive `.swath/lock`, `SetCurrent` first compares the pointer to the expected digest; empty requires absence. A stale comparison is `refresh.ErrCurrentChanged` even if the candidate was pruned. A malformed or nonregular pointer is refused unchanged.

Promotion verifies the candidate belongs to the initial listing, checks allowed part paths and referenced files’ presence and size, and syncs new patch parts and the target manifest. A patch already named at the same path and size in the expected selection need not be synced again. Rolling back to the initial digest first installs the initial manifest’s bytes under that digest. A hard link installs a first pointer; rename replaces one. The directory is synced (SNAPSHOT-1, -5 and -6). [Promotion contract](../../refresh/current.go)

`ClearCurrent` removes a matching pointer or a malformed regular pointer under the same lock and syncs the directory. Already absent succeeds. A different valid digest gives `ErrCurrentChanged`; a nonregular pointer is refused. Clearing retains every snapshot and part.

Default readers follow the [selected manifest](../format/manifest.md). Explicit digest reads verify the initial manifest has neither `initial_manifest_sha256` nor `refreshed_ranges`; later manifests must match both their own digest and the initial listing’s identity. View evidence uses the oldest window among the refreshed ranges touched (even empty ones) and the original listing where it supplies any queried keys. A lookup can prove absence when the refresh covered the key’s names and required ancestors. For a base with gaps, evidence narrows to the key or prefix with `Unlocated` zero only when the ranges also cover every key beginning there. `view.Inventory.Gaps` lists the recorded places bearing on a question. Page tokens bind the initial manifest digest and continue by key across its snapshots.

## Prune a listing's snapshots

Stop concurrent preparations, close readers of snapshots to discard and retain every digest your application records or may reopen. A preparation can lose a new part if pruning runs before its manifest names the part. Prune shares promotion’s lock. Pass kept manifest digests in the `keep` slice. It protects the initial manifest, `CURRENT`, its target and all kept manifests and parts by path and resolved file identity (SNAPSHOT-7 and -8).

The example closed the candidate reader and cleared its pointer to return to the initial listing. Passing nil now deletes the candidate manifest and unreferenced patches. The example checks that opening the retired digest returns `fs.ErrNotExist`.

<!-- example: prune -->
```go
if err := refresh.Prune(ctx, ds, nil); err != nil {
	panic(err)
}
```

Before deleting, prune validates the initial listing, pointer, kept digests and snapshots, both subdirectories and live-part identities. When the pointer selects the initial digest, prune also checks its copy under `manifests/` directly. Invalid or missing kept manifests prevent deletion. Malformed keep digests give `listing.ErrInvalidRequest`. Missing live parts are skipped; other stat errors abort. If a pointer exists the root is synced first. Prune removes only unkept digest manifests, then patch parts, syncing each directory so a crash leaves no kept manifest naming a removed part. It cleans owned `.manifest-*.tmp`, `.part-*.tmp` (including spills) and root `.CURRENT.*.tmp`. It preserves unrelated names and anything holding a kept part, removes empty staging directories and syncs the root. With no pointer, keep set or unrelated files, pruning restores the initial layout. Repeating is safe. When retiring the whole listing, prune before deleting its directory. Windows can refuse removal of a file open without delete sharing. [Prune contract](../../refresh/prune.go)
