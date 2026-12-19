# Snapshot selection and retention rules

Use these rules when selecting, rolling back or retiring the snapshots a refresh wrote in a local dataset. The experimental `refresh` package owns promotion and pruning. Your application owns retention and the lifetime of readers. [Prepare and verify a snapshot](refresh-a-prefix.md)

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
