// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"strings"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// Prune removes from the saved listing in datasetDir every later version
// that keep does not name, and every part, temporary file and spill
// directory a preparation left that neither manifest.json nor a kept
// version names, nor holds a part one of them names.
// keep names versions by the SHA-256 of their manifests, as
// Prepare returns them; manifest.json, the listing as first
// written, and every file it names, whatever its name, are never removed,
// so a Prune with no keep leaves the listing as first written: manifests
// and patches are removed too when Prune leaves them empty (one that holds
// anything else stays), and the dataset directory synced.
//
// Each kept version is opened first (reader.OpenVersion, which checks its
// bytes and that it is a version of this listing): a digest that is not 64
// lowercase hex digits is listing.ErrInvalidRequest, and one that names
// no version of the listing fails the call before anything is removed.
// The dataset directory is opened once and manifests and patches as
// directories of their own, never through a symbolic link or a junction
// (one is refused, before anything is removed); a file is removed only
// when its name is one a preparation gives: <sha256>.json in manifests,
// <sha256>.parquet in patches, and their temporary names. Manifests go
// before parts, each directory synced after, so a crash leaves no kept
// manifest naming a removed part. Removing what is already gone is not an
// error: Prune is idempotent.
//
// The caller must keep every version it still records or may open, run
// no Prepare on the listing while Prune runs (a preparation's
// part may be removed before its manifest names it), and close readers of
// removed versions, whose parts may be gone.
func Prune(ctx context.Context, datasetDir string, keep []string) error {
	kept := map[string]bool{}
	for _, k := range keep {
		if len(k) != 64 || strings.Trim(k, "0123456789abcdef") != "" {
			return fmt.Errorf("%w: a version is named by 64 lowercase hex digits, not %q", listing.ErrInvalidRequest, k)
		}
		kept[k] = true
	}
	d, err := dataset.OpenDir(datasetDir)
	if err != nil {
		return fmt.Errorf("refresh: the dataset directory: %w", err)
	}
	defer d.Close()

	named, err := namedPaths(ctx, d, kept)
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

	keepManifest := func(name, digest string) bool { return kept[digest] || holdsNamed(named, manifestDir, name) }
	if err := removeUnnamed(manifests, ".manifest-", ".json", keepManifest); err != nil {
		return err
	}
	keepPart := func(name, _ string) bool { return holdsNamed(named, partDir, name) }
	if err := removeUnnamed(patches, ".part-", ".parquet", keepPart); err != nil {
		return err
	}
	return removeEmpty(d, manifests, patches)
}

// holdsNamed reports whether name in the directory dir of a listing is a
// path of named, the parts manifest.json and the kept versions name, or a
// directory that holds one: such a name is never removed, whatever it
// looks like.
func holdsNamed(named map[string]bool, dir, name string) bool {
	at := dir + "/" + name
	if named[at] {
		return true
	}
	for path := range named {
		if strings.HasPrefix(path, at+"/") {
			return true
		}
	}
	return false
}

// removeEmpty removes each of dirs that Prune left empty from d, and then
// syncs d. A directory that holds anything stays.
func removeEmpty(d *dataset.Dir, dirs ...*dataset.Sub) error {
	removed := false
	for _, c := range dirs {
		if c == nil {
			continue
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

// namedPaths opens manifest.json and each kept version, which must all
// open, and returns the paths, relative to the dataset directory, of the
// parts they name.
func namedPaths(ctx context.Context, d *dataset.Dir, kept map[string]bool) (map[string]bool, error) {
	named := map[string]bool{}
	add := func(ds *reader.Dataset) {
		for _, f := range ds.Metadata().Manifest.Files() {
			named[f.Path] = true
		}
	}

	initial, err := reader.Open(ctx, d.Source(), seekparquet.OpenOptions{})
	if err != nil {
		return nil, fmt.Errorf("refresh: manifest.json: %w", err)
	}
	add(initial)
	if err := initial.Close(); err != nil {
		return nil, err
	}
	for k := range kept {
		v, err := reader.OpenVersion(ctx, d.Source(), k, seekparquet.OpenOptions{})
		if err != nil {
			return nil, fmt.Errorf("refresh: kept version %s: %w", k, err)
		}
		add(v)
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

// removeUnnamed removes from dir, when there is one, each file named
// <sha256><suffix> and each temporary file, or temporary directory with
// what it holds (a preparation's spill), named tmp*.tmp that keep, given
// the name and its digest (empty for a temporary one), does not hold,
// then syncs dir. Other names are left.
func removeUnnamed(dir *dataset.Sub, tmp, suffix string, keep func(name, digest string) bool) error {
	if dir == nil {
		return nil
	}
	names, err := dir.Names()
	if err != nil {
		return fmt.Errorf("refresh: %s: %w", dir.Name(), err)
	}
	for _, name := range names {
		digest, ok := strings.CutSuffix(name, suffix)
		version := ok && len(digest) == 64 && strings.Trim(digest, "0123456789abcdef") == ""
		if !version {
			digest = ""
		}
		temporary := strings.HasPrefix(name, tmp) && strings.HasSuffix(name, ".tmp")
		if (!temporary && !version) || keep(name, digest) {
			continue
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
