# Opened directories

<a id="a-local-directory"></a>

The experimental `source/local` adapter reads a directory your program already holds on Linux, macOS or Windows. It continues to read that directory if the path or a parent is replaced. Keep the handle open until the source’s `Close` returns, then close it yourself. A source can serve concurrent calls.

## Open and retain the root

Use `local.OpenDirectory` with an absolute path (`media` is its absolute path). The opener checks every component, refuses symbolic links and refuses dot and dot-dot components. `local.OpenSearchDirectory` opens the final directory for traversal without requesting enumeration access. An invalid path matches `listing.ErrInvalidRequest`, a file or refused link matches `listing.ErrNotDirectory`, and `listing.ErrLink` distinguishes refused links. Unsupported systems return `listing.ErrUnsupported`. Native errors such as `os.ErrNotExist`, `os.ErrPermission` and context errors remain testable. [Directory openers](../../source/local/opendir.go)

<!-- example: local -->
```go
root, err := local.OpenDirectory(ctx, media)
if err != nil {
	panic(err)
}
defer root.Close()
src, err := local.Open(root)
if err != nil {
	panic(err)
}
defer src.Close()
```

If supplying your own file, open it with `O_DIRECTORY` and `O_NOFOLLOW` on Linux or macOS. On Windows use `CreateFile` with `FILE_FLAG_BACKUP_SEMANTICS` and `FILE_FLAG_OPEN_REPARSE_POINT`, then wrap the handle with `os.NewFile`. Swath refuses a reparse-point root. Descendant opens never follow junctions, volume mount points or other reparse points.

Windows path selection accepts drive-rooted and UNC share paths. The absolute opener crosses a mount point only after identifying a local volume from the mount point’s handle, opening the volume GUID root from its reparse payload and verifying the result names that root. A remote or unverifiable mount point is `listing.ErrNotDirectory`.

## Page one directory

Use the empty prefix for the root or a directory key ending in `/`. Swath resolves keys relative to the held root, one component at a time, and checks each directory against the root device or macOS volume. A page or lookup releases its temporary descriptors before returning. The Unix resolver needs at most two at once. The source keeps the caller’s root between calls.

A page sorts children by key bytes. Nonroot directory keys include a final slash. The directory itself appears as `Self` on its first page, outside the child limit. The root has no such row. Each child gives its kind and the available size, allocated bytes, modification time, device, inode and link count. Kinds are `dir`, `file`, `symlink`, `other` (such as a FIFO, socket or device) or `unknown` after a failed stat. Live modification times use UTC at filesystem precision. Saved rows have microsecond precision.

A token binds the opened root’s identity (device and inode) and prefix and resumes after the last key. A name present throughout is neither skipped nor repeated. A new name beyond the cursor can appear later; a removed one drops out. Each page reads the directory again, retaining only enough candidates for the page. Memory follows the limit and time follows the directory size. Bound the read with a context deadline. An `objfile.Observer` sees each page as one list operation and each lookup as one metadata operation named by the requested key.

## Look up one entry

A directory named `logs` answers with key `logs/`. A symbolic link at the final name is present as a link. On Unix, a name can contain bytes outside UTF-8. NUL is refused. Operations below a link never follow it. A directory on another device is listed, but paging it fails with `listing.ErrOtherDevice`.

| Condition | Page through this place | Lookup |
| --- | --- | --- |
| Missing name | `listing.ErrNotFound` | Absent on `ENOENT`, or `ENOTDIR` on a component known to be a nonlink. |
| Nondirectory or symbolic link on the path | `listing.ErrNotDirectory` | A nonlink file on the way proves absence; a link on the way leaves the result unknown with reason `listing.ErrNotDirectory`. |
| Another device or volume on the way | `listing.ErrOtherDevice` | Unknown with the same reason. |
| Access denied, overlong system name, I/O failure | `listing.ErrAuth`, `ErrUnsupported`, `ErrUnavailable` respectively | Unknown with the corresponding reason. |

Diagnostics identify the location by depth and the caller’s key, never by more of a path. On case- or normalization-insensitive APFS (macOS) and NTFS (Windows) volumes, use the stored spelling. An alternate spelling gives absent for a lookup and `ErrNotFound` for a directory prefix. macOS checks component names by reading the directories along the path. Linux does not check casefold directories for this difference.

## Walk below a directory

Use the empty prefix or a directory key ending in `/`. A malformed prefix gives `listing.ErrInvalidRequest`. Starting at a missing or inaccessible directory fails as a page there would. A nonroot walk delivers the directory’s own entry, then its descendants from the parallel filesystem walker. On Linux and macOS descent continues from the descriptor opened for that directory. A concurrent rename or symlink substitution cannot mix two directories. Neither entries nor batches have a promised order.

An unreadable directory, a failed stat or a directory on another device (listed but never entered) yields an `Unread`. There is no depth limit. A key over 32 KiB causes an `Unread` of class `listing.ErrUnsupported` for the entry and, for a directory, its subtree. Local walks change no process-wide settings and report no observer requests. [Walk summaries and callbacks](walk-a-source.md)

## Read the volume of an opened directory

`local.ReadRootFacts(ctx, root)` returns independently optional device and allocation values for the directory itself. The device identifier matches `listing.Entry.Device`. For a volume identity use a zero-value `local.VolumeProbe` and call `ReadVolumeID(ctx, root)`. Keep the handle open. The result, when available, has a kind and lowercase hyphenated UUID.

Linux reports filesystem UUIDs for opened mount roots of whole ext4 and XFS filesystems with a matching device UUID link. macOS probes local APFS volumes. Windows reports the host-local volume GUID. An unavailable, ambiguous, unsupported or denied observation returns a nil ID with nil error. Cancellation returns the context error. Copied filesystems can share a UUID. [Volume probe](../../source/local/volumeid.go)

## Read the stored name of an opened entry

`local.StoredName(ctx, entry)` borrows an opened file or directory and obtains its stored basename from the handle, byte for byte. On Windows a file opened as `foo.txt` can return `Foo.txt`. A hard link returns the name used to open it. The path recorded by the program supplies no name here.

A volume root has no basename. It and every Linux or macOS call return `listing.ErrUnsupported`. A failed read returns the native error unless cancellation intervenes before return, in which case the context error takes precedence. [StoredName contract](../../source/local/storedname.go)
