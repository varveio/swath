// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"context"
	"crypto/sha256"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	seekparquet "github.com/varveio/seekparquet/go"
)

// OpenSnapshot opens the dataset at src, as Open does, at the snapshot whose
// manifest's bytes have the SHA-256 manifestSHA256, 64 lowercase hex
// digits: manifest.json (read explicitly, without following CURRENT) when
// its bytes hash to it, otherwise manifests/<manifestSHA256>.json (opened
// through OpenOptions.SnapshotDigest), whose bytes SeekParquet checks
// against its digest and whose extensions.swath.initial_manifest_sha256
// must be the digest of manifest.json, so that a snapshot of another
// listing written to the same directory is not read as one of this listing.
// manifest.json is the listing as first written, and must have neither
// initial_manifest_sha256 nor refreshed_ranges, whichever snapshot is asked
// for: a later snapshot copied over it would otherwise make a lineage of
// its own.
//
// A digest that is not 64 lowercase hex digits, and an opt whose
// ManifestPath or SnapshotDigest is set, are seekparquet.ErrInvalidRequest.
// When manifest.json, or the snapshot's file under manifests, does not
// exist, errors.Is(err, fs.ErrNotExist) is true (preserving SeekParquet's
// CodeNoManifest or CodeMissingManifest refusal in the error chain). A
// snapshot whose bytes do not hash to manifestSHA256 is returned unchanged
// as SeekParquet's CodeManifestMismatch refusal. A snapshot of another
// listing, and a manifest.json that is not a first snapshot, are a
// SemanticError of KindMetadata.
func OpenSnapshot(ctx context.Context, src seekparquet.Source, manifestSHA256 string, opt seekparquet.OpenOptions) (*Dataset, error) {
	if err := checkSnapshotRequest(manifestSHA256, opt); err != nil {
		return nil, err
	}
	return openSnapshot(ctx, src, manifestSHA256, opt)
}

// OpenDirSnapshot opens the dataset in the local directory at dir at the
// snapshot whose manifest has the SHA-256 manifestSHA256, as OpenSnapshot
// does. It opens dir once, as an os.Root, and reads both manifests and
// every part through it, as seekparquet.OpenDir reads a directory, so a
// directory put at dir's path meanwhile is never read; the directory
// stays open until Close. A dir that does not exist is fs.ErrNotExist
// too. As with OpenDir, opt.Read.MetadataPrefetchBytes defaults to 64 KiB;
// a value the caller sets is kept.
func OpenDirSnapshot(ctx context.Context, dir, manifestSHA256 string, opt seekparquet.OpenOptions) (*Dataset, error) {
	if err := checkSnapshotRequest(manifestSHA256, opt); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}

	d, err := openSnapshot(ctx, rootSource{root}, manifestSHA256, localReads(opt))
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	d.root = root
	return d, nil
}

// afterInitial, when set by a test, runs once the snapshot's manifest.json
// has been read, before the later snapshot's manifest is.
var afterInitial func()

// checkSnapshotRequest refuses a digest that is not 64 lowercase hex
// digits and an opt whose ManifestPath or SnapshotDigest is set.
func checkSnapshotRequest(manifestSHA256 string, opt seekparquet.OpenOptions) error {
	if !isSHA256(manifestSHA256) {
		return fmt.Errorf("%w: a snapshot is named by 64 lowercase hex digits, not %q", seekparquet.ErrInvalidRequest, manifestSHA256)
	}
	if opt.ManifestPath != "" {
		return fmt.Errorf("%w: a snapshot is named by its digest, not by OpenOptions.ManifestPath", seekparquet.ErrInvalidRequest)
	}
	if opt.SnapshotDigest != "" {
		return fmt.Errorf("%w: a snapshot is named by its digest argument, not by OpenOptions.SnapshotDigest", seekparquet.ErrInvalidRequest)
	}
	return nil
}

// openSnapshot opens the dataset at src at the snapshot manifestSHA256
// names, as OpenSnapshot states.
func openSnapshot(ctx context.Context, src seekparquet.Source, manifestSHA256 string, opt seekparquet.OpenOptions) (*Dataset, error) {
	initialOpt := opt
	initialOpt.ManifestPath = seekparquet.ManifestName
	initial, err := Open(ctx, src, initialOpt)
	if err != nil {
		return nil, missingManifest(seekparquet.ManifestName, err)
	}
	if err := initial.checkInitial(); err != nil {
		return nil, errors.Join(err, initial.Close())
	}

	initialSHA256 := initial.meta.Manifest.ManifestSHA256
	if initialSHA256 == manifestSHA256 {
		return initial, nil
	}
	if err := initial.Close(); err != nil {
		return nil, err
	}
	if afterInitial != nil {
		afterInitial()
	}

	snapOpt := opt
	snapOpt.SnapshotDigest = manifestSHA256
	d, err := Open(ctx, src, snapOpt)
	if err != nil {
		return nil, missingManifest("snapshot "+manifestSHA256, err)
	}
	if err := d.checkSnapshot(manifestSHA256, initialSHA256); err != nil {
		return nil, errors.Join(err, d.Close())
	}
	return d, nil
}

// missingManifest makes err, from opening the manifest what names, one for
// which errors.Is(err, fs.ErrNotExist) is true when it is SeekParquet's
// refusal of a manifest that does not exist (CodeNoManifest or
// CodeMissingManifest); other errors are returned as they are.
func missingManifest(what string, err error) error {
	switch seekparquet.RefusalCodeOf(err) {
	case seekparquet.CodeNoManifest, seekparquet.CodeMissingManifest:
		return fmt.Errorf("swath reader: %s: %w: %w", what, fs.ErrNotExist, err)
	}
	return err
}

// checkInitial refuses a manifest.json that carries the lineage of a later
// snapshot: an initial_manifest_sha256 or refreshed ranges.
func (d *Dataset) checkInitial() error {
	if d.meta.InitialManifestSHA256 != nil || d.meta.RefreshedRanges != nil {
		return semantic(KindMetadata, "", nil, "%s is not a listing's first snapshot: it has initial_manifest_sha256 or refreshed_ranges", seekparquet.ManifestName)
	}
	return nil
}

// checkSnapshot refuses a snapshot that is not a later snapshot of the
// listing whose manifest.json has the digest initialSHA256.
func (d *Dataset) checkSnapshot(manifestSHA256, initialSHA256 string) error {
	if i := d.meta.InitialManifestSHA256; i == nil || *i != initialSHA256 {
		return semantic(KindMetadata, "", nil, "snapshot %s is not a later snapshot of the listing in manifest.json (%s)", manifestSHA256, initialSHA256)
	}
	return nil
}

// isSHA256 reports whether s is a SHA-256 as a snapshot is named by: 64
// lowercase hex digits.
func isSHA256(s string) bool {
	return len(s) == 2*sha256.Size && strings.Trim(s, "0123456789abcdef") == ""
}
