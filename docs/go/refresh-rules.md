# Refresh and retention rules

Use these rules when replacing rows in a local dataset. The experimental `refresh` package owns source checks and publication. Your application owns source identity where it cannot be verified. [Prepare and verify a snapshot](refresh-a-prefix.md)

<a id="select-read-or-roll-back"></a><a id="prune-a-listings-snapshots"></a>Selecting, rolling back and retiring snapshots have [their own rules](snapshot-rules.md).

## Which keys change

| | Local directory `a/b/` | Object-store prefix |
| --- | --- | --- |
| Request | Directory below the root, ending in slash, with no empty, dot or dot-dot name. | Nonempty UTF-8 key prefix, including partial names. Azure hierarchical namespaces require a directory key ending in slash. |
| Replaced | Exact key `a/b`, all keys starting with `a/b/`, plus exact keys `a` and `a/`. Restate both spellings for every ancestor below the root. Keep intervening names such as `a/b.txt`. | Every key beginning with the prefix, including the exact key. No ancestor, and no slashless spelling of a slash-ending prefix. |
| Absent | Proved missing at the requested directory name. Leave its range empty and restate the ancestors. | No matching key. On hierarchical Azure, a present empty directory has its own object row and is present. |
| Read windows | Look up each ancestor and the directory, then list its contents. Date each ancestor by its lookup and the requested directory by the whole read. | Date the range by the listing. On hierarchical Azure, look up the directory’s own row because the directory listing omits it. |

A malformed request is `listing.ErrInvalidRequest`; a source that supplies no refresh lister is `listing.ErrUnsupported`. Each ancestor lookup starts from the held root, stays on its device and never follows symlinks. Each directory on that path is opened by name from its parent. An absent, nondirectory or unreachable ancestor, or a file or symlink at the prefix, fails with `refresh.ErrIncompleteWalk` before listing. Retry the read or choose a wider prefix if an ancestor disappeared. The listing reopens the directory from the root, so a replacement between lookup and listing can change what is read. On APFS and NTFS an alternate case or normalization spelling at the prefix can yield `Absent`, and at an ancestor it fails. See [stored names and platform limits](local-directories.md#look-up-one-entry).

## When replacement is refused

`refresh.ErrIncompleteWalk` means the read did not prove all the replacement rows. Retry or refresh a wider prefix. A failed or unfinished listing, unread place, unreconciled row count, stat failure, unopenable or off-device directory, or a missing collected symlink target prevents a replacement. A vanished entry between enumeration and stat is omitted as in a full listing. An object-store page with exhausted retries fails the listing.

`Request.AllowUnread` saves a read that located every place it could not read. The walked range records them, and nothing at or under one is proven. A nested mount is a place with reason `other_device`. Other failures above still refuse it. `Request.AllowOtherDevice` records only off-device directories, refusing any unread place before installing. [Partial refreshed ranges](../format/swath-metadata.md#partial-refreshed-ranges)

`refresh.ErrIncompatibleDataset` means the saved rows cannot be reproduced or a missing key would not prove deletion.

- Both sources require matching kind, recorded filters and exclusions, and recorded collected columns. An exclusion intersecting a restated key prevents refresh; the listing's own output is left out instead, and a prefix at or under it refused. When an exclusion contains U+FFFD, Swath treats every key beginning with the bytes before the first replacement character as potentially excluded. A new manifest exceeding default reader limits is refused.
- Local requires whole-root scope. The only allowed filter is the one-filesystem boundary. Refused metadata includes names-only everywhere, links tier outside Windows, statx outside Linux and columns unavailable from the held directory.
- Object stores require matching provider and bucket (Azure account and container), an unfiltered current-object schema and supported collected columns. Versions, generations and soft-deleted blobs are refused. An Azure account whose recorded namespace has changed is refused. A scoped listing must contain the entire requested prefix.
- Prior gaps or an early stop alone do not disqualify the base. A successful replacement proves only its restated ranges.
- If the saved local URI is an absolute path naming an existing directory, the held root must be that directory. A label or a vanished path cannot establish identity. Cloud endpoints are unrecorded: ensure yours serves the original store.

`ReadPatch` refuses what `Prepare` refuses. It also refuses a prefix longer than 4,096 bytes (`reader.ManifestKeyBytes`) with `listing.ErrInvalidRequest`, since `ApplyPatch` takes none. `ApplyPatch` refuses with `refresh.ErrIncompatibleDataset` each listing above that its manifest shows a read would refuse, such as versions, unrecorded collected columns, the names tier or a filter beyond one-filesystem. `CheckPatchBase` makes those refusals of a base and prefix before anything is read.

`refresh.ErrInvalidPatch` means a patch is not one `ReadPatch` wrote for that base. `ApplyPatch` takes the patch and its files as untrusted. It refuses other ranges, a range dated backwards or recording places a reader refuses, and a part missing, named twice or not its digest's bytes. A part that `PatchDir` or `PatchFiles` cannot open, for any cause, counts as missing, and the cause stays in the error. A failed read of an opened part is returned without `ErrInvalidPatch`. Canceling the context ends a blocked read of a part only if the file `PatchFiles` opens implements `seekparquet.ContextBinder`; otherwise the context is checked between reads.

Each part must read in full within `ApplyPatchRequest.Limits` as the listing's schema, its rows in the ranges in key order and each one a reader accepts. The new manifest keeps to those limits too. Each range's read window is recorded within `NotBefore` and `NotAfter`. [ApplyPatch contract](../../refresh/patch.go)

## How a preparation becomes durable

Operations use the opened dataset directory. Spill uses the resolved path, checked against that directory before use. Renaming the directory cannot redirect writes and can fail a preparation before listing or on spill. Windows prevents rename while the directory is held. Symlink or junction substitutions for `manifests` or `patches` are refused.

`ApplyPatch` first copies a patch's parts into temporary files of the dataset directory, which needs room for them all, and checks them there. It installs them only once all pass, so a refused patch leaves no file.

Parts at `patches/<sha256>.parquet` and manifests at `manifests/<sha256>.json` are named by their bytes. Swath syncs a temporary file, hard-links it without replacement and syncs the directory (flushes it on Windows), parts before manifest. An existing regular file with identical bytes is synced and reused. The dataset directory is synced as well. A conflicting file fails with `fs.ErrExist`. Two concurrent preparations both succeed and may share parts. Failed calls clean up their own temporary files and spill but can leave installed, unreferenced parts. A failed sync after linking a manifest can leave the complete manifest visible. A crash can leave temporary files and spill.
