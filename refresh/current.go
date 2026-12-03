// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// ErrCurrentChanged reports that CURRENT did not match expectedCurrent
// (or already existed when expectedCurrent was empty) when SetCurrent
// attempted to update it.
var ErrCurrentChanged = errors.New("refresh: CURRENT does not match expected snapshot")

// Current reads the dataset directory's CURRENT snapshot pointer without
// following symbolic links. When CURRENT does not exist, it returns "",
// nil. When CURRENT is present and valid, it returns its 64-character
// lowercase hex SHA-256 digest. A malformed or non-regular CURRENT returns
// an error (wrapping dataset.ErrInvalidCurrent or dataset.ErrUnsafeLayout).
func Current(ctx context.Context, datasetDir string) (string, error) {
	if datasetDir == "" {
		return "", fmt.Errorf("%w: no dataset directory", listing.ErrInvalidRequest)
	}
	if err := ctx.Err(); err != nil {
		return "", err
	}
	d, err := dataset.OpenDir(datasetDir)
	if err != nil {
		return "", fmt.Errorf("refresh: the dataset directory: %w", err)
	}
	defer d.Close()

	digest, exists, err := d.ReadCurrent()
	if err != nil {
		return "", fmt.Errorf("refresh: %w", err)
	}
	if !exists {
		return "", nil
	}
	return digest, nil
}

// SetCurrent atomically points datasetDir's CURRENT file at the snapshot
// named by manifestSHA256, provided CURRENT currently matches
// expectedCurrent (empty means CURRENT must not yet exist).
//
// SetCurrent first verifies that datasetDir holds a valid initial Swath
// manifest.json without creating .swath/, then acquires the dataset
// directory's exclusive lock (.swath/lock) and checks CURRENT against
// expectedCurrent before opening manifestSHA256 so a stale CAS returns
// ErrCurrentChanged even if the candidate was pruned. It verifies both
// manifest.json and manifestSHA256 (SNAPSHOT-1 forbidden part paths and
// regular-file presence and size under the dataset directory of every
// referenced part), makes the new patch parts and the target manifest
// durable (SNAPSHOT-5), installs manifests/<manifestSHA256>.json on
// rollback to manifest.json, and updates CURRENT atomically. A patch part
// is new unless the snapshot expectedCurrent names it at the same path and
// size: that part was made durable when CURRENT was set to
// expectedCurrent, so the syncs grow with the parts a version adds, not
// with its versions.
//
// Malformed arguments fail with listing.ErrInvalidRequest before any I/O.
// A CURRENT mismatch returns an error matching ErrCurrentChanged; a
// malformed or non-regular CURRENT is refused without modifying CURRENT.
func SetCurrent(ctx context.Context, datasetDir, manifestSHA256, expectedCurrent string) error {
	if datasetDir == "" {
		return fmt.Errorf("%w: no dataset directory", listing.ErrInvalidRequest)
	}
	if !isDigest(manifestSHA256) {
		return fmt.Errorf("%w: a snapshot is named by 64 lowercase hex digits, not %q", listing.ErrInvalidRequest, manifestSHA256)
	}
	if expectedCurrent != "" && !isDigest(expectedCurrent) {
		return fmt.Errorf("%w: expectedCurrent must be empty or 64 lowercase hex digits, not %q", listing.ErrInvalidRequest, expectedCurrent)
	}
	if err := ctx.Err(); err != nil {
		return err
	}

	d, err := dataset.OpenDir(datasetDir)
	if err != nil {
		return fmt.Errorf("refresh: the dataset directory: %w", err)
	}
	defer d.Close()

	if err := verifySwathRoot(ctx, d); err != nil {
		return err
	}

	lock, err := d.Lock(ctx)
	if err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	defer lock.Release()

	if err := lock.Verify(); err != nil {
		return fmt.Errorf("refresh: %w", err)
	}

	// Check CURRENT under the lock before opening manifestSHA256 so a stale
	// CAS whose candidate was pruned returns ErrCurrentChanged instead of
	// missing_manifest, and a corrupt or non-regular CURRENT fails before
	// touching anything.
	got, exists, err := d.ReadCurrent()
	if err != nil {
		// A non-regular CURRENT that fails to open (a socket: ENXIO on
		// Linux) is a layout error, not the open's.
		if _, _, lerr := d.StatPathChain(dataset.CurrentName); errors.Is(lerr, dataset.ErrUnsafeLayout) {
			return fmt.Errorf("refresh: %w", lerr)
		}
		return fmt.Errorf("refresh: %w", err)
	}
	if err := checkCurrentPrecondition(got, exists, expectedCurrent); err != nil {
		return err
	}

	initialMeta, err := openSwathInitial(ctx, d)
	if err != nil {
		return err
	}
	snap, err := reader.OpenSnapshot(ctx, d.Source(), manifestSHA256, seekparquet.OpenOptions{})
	if err != nil {
		return fmt.Errorf("refresh: snapshot %s: %w", manifestSHA256, err)
	}
	meta := snap.Metadata()
	if err := snap.Close(); err != nil {
		return fmt.Errorf("refresh: snapshot %s: %w", manifestSHA256, err)
	}

	initialFiles := initialMeta.Manifest.Files()
	if err := checkSnapshotPartPaths(initialFiles); err != nil {
		return err
	}
	snapFiles := meta.Manifest.Files()
	if err := checkSnapshotPartPaths(snapFiles); err != nil {
		return err
	}

	initialPaths := make(map[string]bool, len(initialFiles))
	for _, f := range initialFiles {
		initialPaths[f.Path] = true
	}
	durable := durableParts(ctx, d, expectedCurrent)
	for _, f := range snapFiles {
		fi, _, err := d.StatPathChain(f.Path)
		if err != nil {
			return fmt.Errorf("refresh: snapshot %s part %s: %w", manifestSHA256, f.Path, err)
		}
		if fi.Size() != f.Bytes {
			return fmt.Errorf("refresh: snapshot %s part %s: size %d, manifest expects %d", manifestSHA256, f.Path, fi.Size(), f.Bytes)
		}

		size, known := durable[f.Path]
		if initialPaths[f.Path] || known && size == f.Bytes {
			continue
		}
		if err := d.SyncFile(f.Path); err != nil {
			return fmt.Errorf("refresh: snapshot %s part %s: %w", manifestSHA256, f.Path, err)
		}
	}

	if meta.InitialManifestSHA256 == nil {
		installed, err := writeManifest(ctx, d, meta.Manifest.Manifest)
		if err != nil {
			return err
		}
		if installed != manifestSHA256 {
			return fmt.Errorf("refresh: installed initial manifest digest %s, want %s", installed, manifestSHA256)
		}
	} else {
		if err := d.SyncFile(path.Join(manifestDir, manifestSHA256+".json")); err != nil {
			return fmt.Errorf("refresh: snapshot %s manifest: %w", manifestSHA256, err)
		}
	}

	if err := lock.Verify(); err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	if err := lock.ReplaceCurrent(manifestSHA256, expectedCurrent); err != nil {
		if errors.Is(err, dataset.ErrCurrentMismatch) {
			return fmt.Errorf("%w: %w", ErrCurrentChanged, err)
		}
		return fmt.Errorf("refresh: %w", err)
	}
	return nil
}

// durableParts maps each part the snapshot digest names to its size: the
// parts SetCurrent synced when it set CURRENT to digest. It is empty for
// an empty digest, and for one that does not open, whose parts SetCurrent
// then syncs as it syncs a new snapshot's.
func durableParts(ctx context.Context, d *dataset.Dir, digest string) map[string]int64 {
	if digest == "" {
		return nil
	}
	snap, err := reader.OpenSnapshot(ctx, d.Source(), digest, seekparquet.OpenOptions{})
	if err != nil {
		return nil
	}
	defer snap.Close()
	sizes := map[string]int64{}
	for _, f := range snap.Metadata().Manifest.Files() {
		sizes[f.Path] = f.Bytes
	}
	return sizes
}

// ClearCurrent removes datasetDir's CURRENT snapshot pointer, so that
// readers open the listing as first written (manifest.json), when CURRENT
// names expectedCurrent or is malformed (a regular file that names no
// snapshot), and syncs the dataset directory; a CURRENT already absent is
// no error. Like SetCurrent, it first verifies that datasetDir holds a
// valid initial Swath manifest.json without creating .swath/, then holds
// the dataset directory's exclusive lock (.swath/lock). A CURRENT that
// names another snapshot (any, when expectedCurrent is empty) returns an
// error matching ErrCurrentChanged, and a non-regular one an error
// wrapping dataset.ErrUnsafeLayout, both leaving CURRENT as it is. No
// snapshot or part is removed: Prune removes what nothing kept names.
//
// Malformed arguments fail with listing.ErrInvalidRequest before any I/O.
func ClearCurrent(ctx context.Context, datasetDir, expectedCurrent string) error {
	if datasetDir == "" {
		return fmt.Errorf("%w: no dataset directory", listing.ErrInvalidRequest)
	}
	if err := validateClearCurrent(ctx, expectedCurrent); err != nil {
		return err
	}

	root, err := os.OpenRoot(datasetDir)
	if err != nil {
		return fmt.Errorf("refresh: the dataset directory: %w", err)
	}
	defer root.Close()

	return ClearCurrentIn(ctx, root, expectedCurrent)
}

// ClearCurrentIn acts like ClearCurrent on an already-open dataset directory.
// The caller keeps root open for the call and owns closing it.
func ClearCurrentIn(ctx context.Context, root *os.Root, expectedCurrent string) error {
	if root == nil {
		return fmt.Errorf("%w: no dataset directory", listing.ErrInvalidRequest)
	}
	if err := validateClearCurrent(ctx, expectedCurrent); err != nil {
		return err
	}

	d := dataset.BorrowDir(root)
	if err := verifySwathRoot(ctx, d); err != nil {
		return err
	}
	lock, err := d.Lock(ctx)
	if err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	defer lock.Release()

	got, exists, err := d.ReadCurrent()
	switch {
	case errors.Is(err, dataset.ErrInvalidCurrent): // names no snapshot
	case err != nil:
		// A non-regular CURRENT that fails to open (a socket: ENXIO on
		// Linux) is a layout error, not the open's.
		if _, _, lerr := d.StatPathChain(dataset.CurrentName); errors.Is(lerr, dataset.ErrUnsafeLayout) {
			return fmt.Errorf("refresh: %w", lerr)
		}
		return fmt.Errorf("refresh: %w", err)
	case !exists:
		return nil
	default:
		if err := checkCurrentPrecondition(got, exists, expectedCurrent); err != nil {
			return err
		}
	}
	if err := lock.Verify(); err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	if err := d.RemoveCurrent(); err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	return nil
}

func validateClearCurrent(ctx context.Context, expectedCurrent string) error {
	if expectedCurrent != "" && !isDigest(expectedCurrent) {
		return fmt.Errorf("%w: expectedCurrent must be empty or 64 lowercase hex digits, not %q", listing.ErrInvalidRequest, expectedCurrent)
	}
	return ctx.Err()
}

// verifySwathRoot checks that d holds a valid initial Swath manifest.json
// without creating .swath/ or taking a lock.
func verifySwathRoot(ctx context.Context, d *dataset.Dir) error {
	_, err := openSwathInitial(ctx, d)
	return err
}

// openSwathInitial opens manifest.json explicitly (without following
// CURRENT) and verifies that it is a valid initial Swath listing manifest
// (extensions.swath present, neither initial_manifest_sha256 nor
// refreshed_ranges set).
func openSwathInitial(ctx context.Context, d *dataset.Dir) (reader.Metadata, error) {
	initial, err := reader.Open(ctx, d.Source(), seekparquet.OpenOptions{ManifestPath: seekparquet.ManifestName})
	if err != nil {
		switch seekparquet.RefusalCodeOf(err) {
		case seekparquet.CodeNoManifest, seekparquet.CodeMissingManifest:
			return reader.Metadata{}, fmt.Errorf("refresh: %s: %w: %w", seekparquet.ManifestName, fs.ErrNotExist, err)
		}
		return reader.Metadata{}, fmt.Errorf("refresh: %s: %w", seekparquet.ManifestName, err)
	}
	meta := initial.Metadata()
	if err := initial.Close(); err != nil {
		return reader.Metadata{}, fmt.Errorf("refresh: %s: %w", seekparquet.ManifestName, err)
	}
	if !meta.Swath {
		return reader.Metadata{}, fmt.Errorf("%w: %s is not a swath listing", ErrIncompatibleDataset, seekparquet.ManifestName)
	}
	if meta.InitialManifestSHA256 != nil || meta.RefreshedRanges != nil {
		return reader.Metadata{}, fmt.Errorf("%w: %s is not a listing's initial snapshot", ErrIncompatibleDataset, seekparquet.ManifestName)
	}
	return meta, nil
}

// checkSnapshotPartPaths enforces SNAPSHOT-1: no part path in a manifest
// adopted via SetCurrent may name manifest.json, CURRENT, or anything under
// manifests/ (including case-folded aliases on case-insensitive filesystems).
func checkSnapshotPartPaths(files []seekparquet.PartFile) error {
	for _, f := range files {
		p := f.Path
		firstSeg, _, _ := strings.Cut(p, "/")
		if strings.EqualFold(firstSeg, dataset.ManifestName) ||
			strings.EqualFold(firstSeg, dataset.CurrentName) ||
			strings.EqualFold(firstSeg, dataset.ManifestsDir) {
			return fmt.Errorf("%w: snapshot names forbidden part path %q", ErrIncompatibleDataset, p)
		}
	}
	return nil
}

// checkCurrentPrecondition verifies that CURRENT's state (got, exists)
// matches expected, returning an error wrapping ErrCurrentChanged and
// dataset.ErrCurrentMismatch otherwise.
func checkCurrentPrecondition(got string, exists bool, expected string) error {
	if expected == "" {
		if exists {
			return fmt.Errorf("%w: %w: %s already names %s", ErrCurrentChanged, dataset.ErrCurrentMismatch, dataset.CurrentName, got)
		}
		return nil
	}
	if !exists {
		return fmt.Errorf("%w: %w: %s is absent, expected %s", ErrCurrentChanged, dataset.ErrCurrentMismatch, dataset.CurrentName, expected)
	}
	if got != expected {
		return fmt.Errorf("%w: %w: %s names %s, expected %s", ErrCurrentChanged, dataset.ErrCurrentMismatch, dataset.CurrentName, got, expected)
	}
	return nil
}

// isDigest reports whether s is 64 lowercase hexadecimal digits.
func isDigest(s string) bool {
	return len(s) == 64 && strings.Trim(s, "0123456789abcdef") == ""
}
