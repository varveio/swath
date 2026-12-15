# Refresh a saved prefix

<a id="refresh-part-of-a-saved-listing"></a>

Replace the rows for one directory or key prefix and check the new snapshot before default readers see it. A snapshot selects logical rows from Parquet parts, including slices of earlier parts. The original listing and earlier snapshots remain readable. Unlike `swath list --seed-from`, which lists the whole scope again, a refresh lists only the prefix. [Manifest selection](../format/manifest.md)

## Before you begin

Use an eligible saved listing on a **local filesystem that supports hard links**, including NTFS. The experimental `refresh` package works on Linux, macOS and Windows. Its source can be a held local directory, an S3 or S3-compatible bucket, a GCS bucket, an Azure container or a Vercel Blob store. Open the same source the listing describes. A root label or custom object-store endpoint may leave identity checks to you. [Eligibility and caller obligations](refresh-rules.md)

The example starts with `logs/old` and `notes.txt` in a local directory. Its [complete program](../../refresh/example_test.go) saves a stat listing to a sibling directory, then renames `logs/old` to `logs/new` in the source. Readers can keep using the saved listing while you prepare the change.

## 1. Record the base and the expected selection

Read `refresh.Current(ctx, ds)`. Its empty result means there is no pointer. In that case obtain the SHA-256 of the initial manifest by opening `manifest.json` explicitly. Otherwise build on the returned digest. Preserve the original expected value, including the empty string, for promotion.

<!-- example: base -->
```go
expected, err := refresh.Current(ctx, ds)
if err != nil {
	panic(err)
}
baseDigest := expected
if expected == "" {
	base, err := reader.OpenDir(ctx, ds, seekparquet.OpenOptions{ManifestPath: "manifest.json"})
	if err != nil {
		panic(err)
	}
	baseDigest = base.Metadata().Manifest.ManifestSHA256
	if err := base.Close(); err != nil {
		panic(err)
	}
}
```

## 2. Prepare the replacement

`Prepare` lists the requested prefix and writes new immutable parts and a manifest in the dataset directory. A cloud refresh sends the provider’s listing and any required metadata requests, with the provider’s usual charges. Anyone who receives the candidate digest and has access to the directory can read it immediately. Readers following `CURRENT` keep their previous selection during preparation.

<!-- example: prepare -->
```go
result, err := refresh.Prepare(ctx, refresh.Request{
	Source: src, DatasetDir: ds, BaseManifestSHA256: baseDigest, Prefix: []byte("logs/"),
})
if err != nil {
	panic(err)
}
```

Swath reproduces the saved metadata tier and collected columns. A local listing that collected `link_target` reads symlink targets again. S3 can reproduce `owner_id` and `owner_display_name` collected with `--s3-fetch-owner`; Azure can reproduce its optional `metadata`, `tags` and immutability columns. Windows can report a directory’s earlier modification time immediately after a change because NTFS updates its entry in the parent when a handle closes.

Set `Workers` for parallel listing or keep zero for the source default (64 on S3, GCS and Azure, four on Vercel). A flat bucket prefix of one page can take one list request. Azure namespace checks and directory lookups can add requests. R2 and Vercel list folder by folder. `SortBuffer` bounds in-memory row sorting in bytes, default 128 MiB, as for `command.ListOptions.SortBuffer`. Excess rows spill under `patches/.part-*-spill.tmp/`. Parts use the listing’s default cut size. A large replacement can span several parts. Local directory and ancestor rows are written as a separate small part.

A read that cannot read a place under the prefix fails with `refresh.ErrIncompleteWalk` unless you set `AllowUnread`, which saves the read and records the places it missed. [When replacement is refused](refresh-rules.md#when-replacement-is-refused)

For counts or other work from this read, supply `Emit`. It receives serial borrowed batches, the local prefix directory’s own entry first when present, and unread places in their own batches. Calls never overlap, but a long run of unread places with no entries between can arrive from a listing worker rather than your goroutine. An error you return stops preparation. Local modification times in these entries use the parts’ microsecond precision. Inspect `Result.Summary` for accepted entries, unread places and the whole read window. `Absent` reports proven absence, `Replaced` gives this call’s ranges and read windows, and `PublishedAt` is the timestamp in the new manifest.

### Read on one machine, write on another

When the source is read on a machine other than the one that keeps the listing, split `Prepare` in two. `ReadPatch` runs where the source is: it takes the base snapshot's manifest bytes in place of the dataset directory, admits and lists the prefix as `Prepare` does, and writes the parts of its rows into a directory of your choice under `patches/`. It returns a `Patch`, plain data you can encode as JSON, that names those parts by their SHA-256 and records the ranges they replace. Carry the patch and its files to the listing's machine, then call `ApplyPatch` there with the dataset directory, the base digest and the directory that holds the files. It writes the same snapshot `Prepare` would and returns the same `Result`.

`ApplyPatch` treats the patch as untrusted. A patch for another snapshot, ranges that a read of its prefix does not replace, a range dated backwards or with places a reader would refuse, a part missing, named twice or with other bytes than its digest, and a part that does not read in full as one of the listing's schema, with every row in the ranges in key order and every page decoded within `ApplyRequest.Limits`, are refused with `refresh.ErrInvalidPatch`. A listing with a filter other than the one a listing of its kind applies of itself is refused with `refresh.ErrIncompatibleDataset`, as `Prepare` refuses it. The parts are copied into temporary files of the dataset directory, their digests checked against the bytes copied, and installed only once they pass, so a refused patch writes no snapshot and leaves no file. Give `NotBefore` and `NotAfter`, when the read can have been made by the clock of the listing's machine: each range's window is recorded within them. The read's own report in `Result` (`Summary`, `Absent`, `CompleteButLeftOut`) is the patch's, unchecked.

## 3. Verify the candidate

Open the candidate explicitly by the returned digest. Check its schemas and create an inventory view to read the rows selected by the manifest. The view borrows the dataset: keep it open through your last read.

<!-- example: verify -->
```go
candidate, err := reader.OpenDirSnapshot(ctx, ds, result.ManifestSHA256, seekparquet.OpenOptions{})
if err != nil {
	panic(err)
}
if err := candidate.CheckSchema(ctx); err != nil {
	panic(err)
}
inventory, err := view.Open(candidate)
if err != nil {
	panic(err)
}
```

Check both sides of the edit and an unaffected key. Here the candidate must answer absent for `logs/old` and present for `logs/new` and `notes.txt`. Unknown is insufficient for any of these assertions. Reading all physical files would include superseded rows. [Reader and inventory view](../../reader/README.md#the-inventory-view)

## 4. Promote it for default readers

Promotion changes what **other readers opening the dataset** see. Pass the candidate digest and the expected selection you recorded before preparing it.

<!-- example: promote -->
```go
if err := refresh.SetCurrent(ctx, ds, result.ManifestSHA256, expected); err != nil {
	panic(err)
}
```

If another writer changed the selection, `errors.Is(err, refresh.ErrCurrentChanged)` tells you promotion lost the comparison. Read the new selection and decide whether to rebuild your change on it. Replacing only the expected value can discard someone else’s intervening refresh.

## Check it worked

The example reads `Current` again and checks it equals the candidate digest. New `reader.Open`, `reader.OpenDir` and `view.OpenDir` calls, the show command and saved-dataset totals now use that snapshot. Explicit digest reads can still open the initial and retained snapshots. A malformed pointer, missing target or mismatched digest fails the read without fallback.

## Next

[Check the replacement ranges, roll back or prune unneeded snapshots](refresh-rules.md).
