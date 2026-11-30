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

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// Prune removes from the saved listing in datasetDir every later version
// that keep does not name, every part that neither manifest.json nor a
// kept version names, and every temporary file a preparation left. keep
// names versions by the SHA-256 of their manifests, as PrepareDirectory
// returns them; manifest.json, the listing as first written, and the parts
// it names are never removed, so a Prune with no keep leaves the listing
// as first written.
//
// Each kept version is opened first (reader.OpenVersion, which checks its
// bytes and that it is a version of this listing): a digest that is not 64
// lowercase hex digits is listing.ErrInvalidRequest, and one that names
// no version of the listing fails the call before anything is removed.
// The dataset directory is opened once and manifests and patches as
// directories of their own, never through a symbolic link (one is
// refused, before anything is removed); a file is removed only when its
// name is one a preparation gives: <sha256>.json in manifests,
// <sha256>.parquet in patches, and their temporary files. Manifests go
// before parts, each directory synced after, so a crash leaves no kept
// manifest naming a removed part. Removing what is already gone is not an
// error: Prune is idempotent.
//
// The caller must keep every version it still records or may open, run
// no PrepareDirectory on the listing while Prune runs (a preparation's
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
	d, err := openDatasetDir(datasetDir)
	if err != nil {
		return fmt.Errorf("refresh: the dataset directory: %w", err)
	}
	defer d.Close()

	named, err := namedParts(ctx, d, kept)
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

	if err := removeUnnamed(manifests, ".manifest-", ".json", func(digest string) bool { return kept[digest] }); err != nil {
		return err
	}
	return removeUnnamed(patches, ".part-", ".parquet", func(digest string) bool { return named[digest] })
}

// namedParts opens manifest.json and each kept version, which must all
// open, and returns the digests of the parts under patches they name.
func namedParts(ctx context.Context, d *datasetDir, kept map[string]bool) (map[string]bool, error) {
	named := map[string]bool{}
	add := func(ds *reader.Dataset) {
		for _, f := range ds.Metadata().Manifest.Files() {
			if digest, ok := strings.CutPrefix(f.Path, partDir+"/"); ok {
				named[strings.TrimSuffix(digest, ".parquet")] = true
			}
		}
	}

	initial, err := reader.Open(ctx, d.source(), seekparquet.OpenOptions{})
	if err != nil {
		return nil, fmt.Errorf("refresh: manifest.json: %w", err)
	}
	add(initial)
	if err := initial.Close(); err != nil {
		return nil, err
	}
	for k := range kept {
		v, err := reader.OpenVersion(ctx, d.source(), k, seekparquet.OpenOptions{})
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

// existingChild opens the directory name of d as childDir does, nil when
// it is not there.
func existingChild(d *datasetDir, name string) (*childDir, error) {
	c, err := d.child(name, false)
	if errors.Is(err, fs.ErrNotExist) {
		return nil, nil
	}
	return c, err
}

// removeUnnamed removes from dir, when there is one, each file named
// <sha256><suffix> whose digest keep does not hold and each temporary
// file named tmp*.tmp, then syncs dir. Other names are left.
func removeUnnamed(dir *childDir, tmp, suffix string, keep func(digest string) bool) error {
	if dir == nil {
		return nil
	}
	names, err := dir.names()
	if err != nil {
		return fmt.Errorf("refresh: %s: %w", dir.name, err)
	}
	for _, name := range names {
		digest, ok := strings.CutSuffix(name, suffix)
		version := ok && len(digest) == 64 && strings.Trim(digest, "0123456789abcdef") == ""
		temporary := strings.HasPrefix(name, tmp) && strings.HasSuffix(name, ".tmp")
		if !temporary && (!version || keep(digest)) {
			continue
		}
		if err := dir.remove(name); err != nil && !errors.Is(err, fs.ErrNotExist) {
			return fmt.Errorf("refresh: %s/%s: %w", dir.name, name, err)
		}
	}
	if err := dir.sync(); err != nil {
		return fmt.Errorf("refresh: sync %s: %w", dir.name, err)
	}
	return nil
}
