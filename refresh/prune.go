// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// Prune removes from the saved listing in datasetDir every later snapshot
// that neither keep nor CURRENT names, and every part, temporary file and
// spill directory a preparation or SetCurrent left that neither
// manifest.json, CURRENT, nor a kept snapshot names, nor holds a part one
// of them names. keep names snapshots by the SHA-256 of their manifests,
// as Prepare returns them; manifest.json (the listing as first written),
// CURRENT (when present) and the snapshot CURRENT names, and every file
// they name (matched both by path and by resolved file identity), whatever
// its name, are never removed. When CURRENT is absent and keep is empty,
// Prune leaves the listing as first written: manifests and patches are
// removed too when Prune leaves them empty (one that holds anything else
// stays), and the dataset directory synced.
//
// Prune first verifies that datasetDir holds a valid initial Swath
// manifest.json without creating .swath/, then holds the dataset
// directory's exclusive lock (.swath/lock) to coordinate with SetCurrent.
// If CURRENT is present, it is read first (a malformed or non-regular
// CURRENT is refused before anything is removed), its snapshot is kept
// alongside keep, and the dataset root is synced before any deletion
// (SNAPSHOT-8). Each kept snapshot and CURRENT is opened first
// (reader.OpenSnapshot, which checks its bytes and that it is a snapshot of
// this listing), and every live part they reference is verified on disk
// without following symbolic links: a digest that is not 64 lowercase hex
// digits is listing.ErrInvalidRequest, and a missing or invalid snapshot or
// any live-part stat error other than not found fails the call before
// anything is removed. Missing live parts are skipped. The dataset
// directory is opened once and manifests and patches as directories of
// their own, never through a symbolic link or a junction (one is refused,
// before anything is removed); a file is removed only when its name is one
// a preparation or SetCurrent gives: <sha256>.json in manifests,
// <sha256>.parquet in patches, their temporary names, and orphaned
// .CURRENT.*.tmp files in the dataset root. Manifests go before parts, each
// directory synced after, so a crash leaves no kept manifest naming a
// removed part. Removing what is already gone is not an error: Prune is
// idempotent.
//
// The caller must keep every snapshot it still records or may open, run
// no Prepare on the listing while Prune runs (a preparation's
// part may be removed before its manifest names it), and close readers of
// removed snapshots, whose parts may be gone.
func Prune(ctx context.Context, datasetDir string, keep []string) error {
	if datasetDir == "" {
		return fmt.Errorf("%w: no dataset directory", listing.ErrInvalidRequest)
	}
	if err := validatePrune(ctx, keep); err != nil {
		return err
	}

	root, err := os.OpenRoot(datasetDir)
	if err != nil {
		return fmt.Errorf("refresh: the dataset directory: %w", err)
	}
	defer root.Close()

	return PruneIn(ctx, root, keep)
}

// PruneIn acts like Prune on an already-open dataset directory.
// The caller keeps root open for the call and owns closing it.
func PruneIn(ctx context.Context, root *os.Root, keep []string) error {
	if root == nil {
		return fmt.Errorf("%w: no dataset directory", listing.ErrInvalidRequest)
	}
	if err := validatePrune(ctx, keep); err != nil {
		return err
	}

	kept := make(map[string]bool, len(keep))
	for _, k := range keep {
		kept[k] = true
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

	if err := lock.Verify(); err != nil {
		return fmt.Errorf("refresh: %w", err)
	}

	cur, hasCurrent, err := d.ReadCurrent()
	if err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	if hasCurrent {
		kept[cur] = true
	}

	named, err := namedPaths(ctx, d, kept, cur)
	if err != nil {
		return err
	}
	manifests, err := existingChild(d, manifestDir)
	if err != nil {
		return err
	}
	defer manifests.Close()
	patches, err := existingChild(d, partDir)
	if err != nil {
		return err
	}
	defer patches.Close()

	// SNAPSHOT-8: ensure CURRENT's directory entry is durable on disk before
	// removing any earlier snapshot manifest or part.
	if hasCurrent {
		if err := d.Sync(); err != nil {
			return fmt.Errorf("refresh: sync before prune: %w", err)
		}
	}

	if err := lock.Verify(); err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	keepManifest := func(name, digest string) (bool, error) {
		if kept[digest] {
			return true, nil
		}
		return holdsNamed(d, named, manifestDir, name)
	}
	if err := removeUnnamed(manifests, ".manifest-", ".json", keepManifest, lock.Verify); err != nil {
		return err
	}

	if err := lock.Verify(); err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	keepPart := func(name, _ string) (bool, error) {
		return holdsNamed(d, named, partDir, name)
	}
	if err := removeUnnamed(patches, ".part-", ".parquet", keepPart, lock.Verify); err != nil {
		return err
	}

	if err := lock.Verify(); err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	var tempCheckErr error
	if err := lock.CleanCurrentTemps(func(name string) bool {
		keep, err := named.matchesRootFile(d, name)
		if err != nil {
			if tempCheckErr == nil {
				tempCheckErr = err
			}
			return true
		}
		return keep
	}); err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	if tempCheckErr != nil {
		return fmt.Errorf("refresh: %w", tempCheckErr)
	}

	if err := lock.Verify(); err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	return removeEmpty(d, lock.Verify, manifests, patches)
}

func validatePrune(ctx context.Context, keep []string) error {
	for _, k := range keep {
		if !isDigest(k) {
			return fmt.Errorf("%w: a snapshot is named by 64 lowercase hex digits, not %q", listing.ErrInvalidRequest, k)
		}
	}
	return ctx.Err()
}

// keptDir is a parent directory of one or more live parts, paired with a
// sample relative path from that directory down to a live part so directory
// candidates can be tested for os.SameFile identity through Dir.StatPathChain.
type keptDir struct {
	info       fs.FileInfo
	sampleFile string
}

// keptFiles records every live part referenced by manifest.json, CURRENT,
// and kept snapshots, both by relative path string and by resolved file and
// parent-directory identity (os.SameFile).
type keptFiles struct {
	paths map[string]bool
	files []fs.FileInfo
	dirs  []keptDir
}

func (k *keptFiles) hasFile(fi fs.FileInfo) bool {
	for _, live := range k.files {
		if os.SameFile(fi, live) {
			return true
		}
	}
	return false
}

func (k *keptFiles) hasDir(di fs.FileInfo) bool {
	for _, live := range k.dirs {
		if os.SameFile(di, live.info) {
			return true
		}
	}
	return false
}

func (k *keptFiles) add(d *dataset.Dir, ds *reader.Dataset) error {
	for _, f := range ds.Metadata().Manifest.Files() {
		if k.paths[f.Path] {
			continue
		}
		fi, pdirs, err := d.StatPathChain(f.Path)
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			return fmt.Errorf("refresh: live part %s: %w", f.Path, err)
		}
		k.paths[f.Path] = true
		k.files = append(k.files, fi)
		parts := strings.Split(f.Path, "/")
		for i, di := range pdirs {
			if k.hasDir(di) {
				continue
			}
			k.dirs = append(k.dirs, keptDir{
				info:       di,
				sampleFile: strings.Join(parts[i+1:], "/"),
			})
		}
	}
	return nil
}

// matchesRootFile reports whether a candidate regular file in the dataset
// root matches any live part by path or resolved file identity.
func (k *keptFiles) matchesRootFile(d *dataset.Dir, name string) (bool, error) {
	if k.paths[name] {
		return true, nil
	}
	fi, _, err := d.StatPathChain(name)
	if err == nil {
		return k.hasFile(fi), nil
	}
	if errors.Is(err, fs.ErrNotExist) || errors.Is(err, dataset.ErrUnsafeLayout) {
		return false, nil
	}
	return true, fmt.Errorf("stat %s: %w", name, err)
}

// holdsNamed reports whether name in the directory dir of a listing is a
// live part of named (by path or os.SameFile identity), or a directory that
// holds one (by path prefix or os.SameFile identity): such a name is never
// removed, whatever it looks like.
func holdsNamed(d *dataset.Dir, named *keptFiles, dir, name string) (bool, error) {
	at := dir + "/" + name
	if named.paths[at] {
		return true, nil
	}
	for p := range named.paths {
		if strings.HasPrefix(p, at+"/") {
			return true, nil
		}
	}
	fi, _, err := d.StatPathChain(at)
	if err == nil {
		return named.hasFile(fi), nil
	}
	if errors.Is(err, fs.ErrNotExist) {
		return false, nil
	}
	if !errors.Is(err, dataset.ErrUnsafeLayout) {
		return true, fmt.Errorf("refresh: stat %s: %w", at, err)
	}
	// at is not a regular file (e.g. a directory or symlink). Check whether
	// it resolves to any live parent directory without following symlinks.
	for _, kd := range named.dirs {
		probe := at + "/" + kd.sampleFile
		pfi, pdirs, perr := d.StatPathChain(probe)
		if perr == nil {
			if (len(pdirs) >= 2 && os.SameFile(pdirs[1], kd.info)) || named.hasFile(pfi) {
				return true, nil
			}
			continue
		}
		if errors.Is(perr, fs.ErrNotExist) || errors.Is(perr, dataset.ErrUnsafeLayout) {
			continue
		}
		return true, fmt.Errorf("refresh: stat %s: %w", probe, perr)
	}
	return false, nil
}

// removeEmpty removes each of dirs that Prune left empty from d, and then
// syncs d. verify is checked immediately before each directory removal. A
// directory that holds anything stays.
func removeEmpty(d *dataset.Dir, verify func() error, dirs ...*dataset.Sub) error {
	removed := false
	for _, c := range dirs {
		if c == nil {
			continue
		}
		if err := verify(); err != nil {
			return fmt.Errorf("refresh: %w", err)
		}
		r, err := c.RemoveIfEmpty()
		if err != nil {
			return fmt.Errorf("refresh: remove %s: %w", c.Name(), err)
		}
		removed = removed || r
	}
	if !removed {
		return nil
	}
	if err := d.Sync(); err != nil {
		return fmt.Errorf("refresh: sync the dataset directory: %w", err)
	}
	return nil
}

// namedPaths opens manifest.json explicitly (without following CURRENT)
// and each kept snapshot, which must all open, stats every referenced part
// without following symbolic links, and returns their paths and resolved
// file and parent-directory identities. When current is non-empty and
// equals manifest.json's own digest (a rollback via SetCurrent), it also
// verifies manifests/<current>.json directly so a missing or tampered
// rollback copy fails before anything is removed.
func namedPaths(ctx context.Context, d *dataset.Dir, kept map[string]bool, current string) (*keptFiles, error) {
	named := &keptFiles{paths: map[string]bool{}}

	initial, err := reader.Open(ctx, d.Source(), seekparquet.OpenOptions{ManifestPath: seekparquet.ManifestName})
	if err != nil {
		return nil, fmt.Errorf("refresh: manifest.json: %w", err)
	}
	initialMeta := initial.Metadata()
	if !initialMeta.Swath || initialMeta.InitialManifestSHA256 != nil || initialMeta.RefreshedRanges != nil {
		_ = initial.Close()
		return nil, fmt.Errorf("%w: %s is not a valid initial swath listing", ErrIncompatibleDataset, seekparquet.ManifestName)
	}
	initialSHA256 := initialMeta.Manifest.ManifestSHA256
	if err := named.add(d, initial); err != nil {
		_ = initial.Close()
		return nil, err
	}
	if err := initial.Close(); err != nil {
		return nil, err
	}
	for k := range kept {
		v, err := reader.OpenSnapshot(ctx, d.Source(), k, seekparquet.OpenOptions{})
		if err != nil {
			return nil, fmt.Errorf("refresh: kept snapshot %s: %w", k, err)
		}
		if err := named.add(d, v); err != nil {
			_ = v.Close()
			return nil, err
		}
		if err := v.Close(); err != nil {
			return nil, err
		}
	}
	if current != "" && current == initialSHA256 {
		v, err := reader.Open(ctx, d.Source(), seekparquet.OpenOptions{SnapshotDigest: current})
		if err != nil {
			return nil, fmt.Errorf("refresh: current snapshot %s: %w", current, err)
		}
		if err := named.add(d, v); err != nil {
			_ = v.Close()
			return nil, err
		}
		if err := v.Close(); err != nil {
			return nil, err
		}
	}
	return named, nil
}

// existingChild opens the directory name of d as dataset.Dir.Sub does,
// nil when it is not there.
func existingChild(d *dataset.Dir, name string) (*dataset.Sub, error) {
	c, err := d.Sub(name, false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	if err != nil {
		return nil, fmt.Errorf("refresh: %w", err)
	}
	return c, nil
}

// beforePruneRemove, if non-nil, runs in removeUnnamed after deciding to
// remove dir/name and immediately before re-verifying the dataset lock and
// unlinking it. Tests set it via BeforePruneRemove.
var beforePruneRemove func(dir, name string)

// removeUnnamed removes from dir, when there is one, each file named
// <sha256><suffix> and each temporary file, or temporary directory with
// what it holds (a preparation's spill), named tmp*.tmp that keep, given
// the name and its digest (empty for a temporary one), does not hold,
// then syncs dir. verify is checked immediately before each removal so a
// lost or replaced dataset lock stops pruning before unlinking. Other names
// are left.
func removeUnnamed(dir *dataset.Sub, tmp, suffix string, keep func(name, digest string) (bool, error), verify func() error) error {
	if dir == nil {
		return nil
	}
	names, err := dir.Names()
	if err != nil {
		return fmt.Errorf("refresh: %s: %w", dir.Name(), err)
	}
	for _, name := range names {
		digest, ok := strings.CutSuffix(name, suffix)
		snapshot := ok && isDigest(digest)
		if !snapshot {
			digest = ""
		}
		temporary := strings.HasPrefix(name, tmp) && strings.HasSuffix(name, ".tmp")
		if !temporary && !snapshot {
			continue
		}
		held, err := keep(name, digest)
		if err != nil {
			return err
		}
		if held {
			continue
		}
		if hook := beforePruneRemove; hook != nil {
			hook(dir.Name(), name)
		}
		if err := verify(); err != nil {
			return fmt.Errorf("refresh: %w", err)
		}
		remove := dir.Remove
		if temporary {
			remove = dir.RemoveAll // a preparation's spill is a directory
		}
		if err := remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("refresh: %s/%s: %w", dir.Name(), name, err)
		}
	}
	if err := dir.Sync(); err != nil {
		return fmt.Errorf("refresh: sync %s: %w", dir.Name(), err)
	}
	return nil
}
