// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"strings"

	seekparquet "github.com/varveio/seekparquet/go"
)

// versionDir is the directory under a dataset's root that holds the
// manifests of its later versions, each named by its SHA-256.
const versionDir = "manifests"

// OpenVersion opens the dataset at src, as Open does, at the version whose
// manifest's bytes have the SHA-256 manifestSHA256, 64 lowercase hex
// digits: manifest.json when its bytes hash to it, otherwise
// manifests/<manifestSHA256>.json, whose bytes must hash to its name and
// whose extensions.swath.initial_manifest_sha256 must be the digest of
// manifest.json, so that a version of another listing written to the same
// directory is not read as one of this listing. manifest.json is the
// listing as first written, and must have neither
// initial_manifest_sha256 nor refreshed_ranges, whichever version is
// asked for: a later version copied over it would otherwise make a
// lineage of its own.
//
// A digest that is not 64 lowercase hex digits, and an opt whose
// ManifestPath is set, are seekparquet.ErrInvalidRequest. When
// manifest.json, or the version's file under manifests, does not exist,
// errors.Is(err, fs.ErrNotExist) is true. A manifest whose bytes do not
// hash to its name, a version of another listing, and a manifest.json
// that is not a first version are a SemanticError of KindMetadata.
func OpenVersion(ctx context.Context, src seekparquet.Source, manifestSHA256 string, opt seekparquet.OpenOptions) (*Dataset, error) {
	if err := checkVersionRequest(manifestSHA256, opt); err != nil {
		return nil, err
	}
	return openVersion(manifestSHA256, opt, func(opt seekparquet.OpenOptions) (*seekparquet.Dataset, error) {
		return seekparquet.OpenDataset(ctx, src, opt)
	})
}

// OpenDirVersion opens the dataset in the local directory at dir at the
// version whose manifest has the SHA-256 manifestSHA256, as OpenVersion
// does. It opens dir once, as an os.Root, and reads both manifests and
// every part through it, as seekparquet.OpenDir reads a directory, so a
// directory put at dir's path meanwhile is never read; the directory
// stays open until Close. A dir that does not exist is fs.ErrNotExist
// too.
func OpenDirVersion(ctx context.Context, dir, manifestSHA256 string, opt seekparquet.OpenOptions) (*Dataset, error) {
	if err := checkVersionRequest(manifestSHA256, opt); err != nil {
		return nil, err
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		return nil, err
	}

	d, err := openVersion(manifestSHA256, opt, func(opt seekparquet.OpenOptions) (*seekparquet.Dataset, error) {
		return seekparquet.OpenDataset(ctx, rootSource{root}, opt)
	})
	if err != nil {
		return nil, errors.Join(err, root.Close())
	}
	d.root = root
	return d, nil
}

// afterInitial, when set by a test, runs once the version's manifest.json
// has been read, before the later version's manifest is.
var afterInitial func()

// checkVersionRequest refuses a digest that is not 64 lowercase hex
// digits and an opt whose ManifestPath is set.
func checkVersionRequest(manifestSHA256 string, opt seekparquet.OpenOptions) error {
	if !isSHA256(manifestSHA256) {
		return fmt.Errorf("%w: a version is named by 64 lowercase hex digits, not %q", seekparquet.ErrInvalidRequest, manifestSHA256)
	}
	if opt.ManifestPath != "" {
		return fmt.Errorf("%w: a version is named by its digest, not by OpenOptions.ManifestPath", seekparquet.ErrInvalidRequest)
	}
	return nil
}

// openVersion resolves the version manifestSHA256 names through openAt,
// which opens the dataset at opt.ManifestPath.
func openVersion(manifestSHA256 string, opt seekparquet.OpenOptions, openAt func(seekparquet.OpenOptions) (*seekparquet.Dataset, error)) (*Dataset, error) {
	sp, err := openAt(opt)
	if err != nil {
		return nil, missingManifest(seekparquet.ManifestName, err)
	}
	initial, err := open(sp)
	if err != nil {
		return nil, err
	}
	if err := initial.checkInitial(); err != nil {
		return nil, errors.Join(err, initial.Close())
	}

	initialSHA256 := digest(initial.meta.Manifest.Manifest)
	if initialSHA256 == manifestSHA256 {
		return initial, nil
	}
	if err := initial.Close(); err != nil {
		return nil, err
	}
	if afterInitial != nil {
		afterInitial()
	}

	opt.ManifestPath = path.Join(versionDir, manifestSHA256+".json")
	sp, err = openAt(opt)
	if err != nil {
		return nil, missingManifest("version "+manifestSHA256, err)
	}
	d, err := open(sp)
	if err != nil {
		return nil, err
	}
	if err := d.checkVersion(manifestSHA256, initialSHA256); err != nil {
		return nil, errors.Join(err, d.Close())
	}
	return d, nil
}

// missingManifest makes err, from opening the manifest what names, one for
// which errors.Is(err, fs.ErrNotExist) is true when it is SeekParquet's
// refusal of a manifest that does not exist; other errors are returned as
// they are.
func missingManifest(what string, err error) error {
	if seekparquet.RefusalCodeOf(err) == seekparquet.CodeNoManifest {
		return fmt.Errorf("swath reader: %s: %w: %w", what, fs.ErrNotExist, err)
	}
	return err
}

// checkInitial refuses a manifest.json that carries the lineage of a later
// version: an initial_manifest_sha256 or refreshed ranges.
func (d *Dataset) checkInitial() error {
	if d.meta.InitialManifestSHA256 != nil || d.meta.RefreshedRanges != nil {
		return semantic(KindMetadata, "", nil, "%s is not a listing's first version: it has initial_manifest_sha256 or refreshed_ranges", seekparquet.ManifestName)
	}
	return nil
}

// checkVersion refuses a version whose manifest's bytes do not hash to
// manifestSHA256, or that is not a later version of the listing whose
// manifest.json has the digest initialSHA256.
func (d *Dataset) checkVersion(manifestSHA256, initialSHA256 string) error {
	if got := digest(d.meta.Manifest.Manifest); got != manifestSHA256 {
		return semantic(KindMetadata, "", nil, "version %s: the manifest's bytes hash to %s", manifestSHA256, got)
	}
	if i := d.meta.InitialManifestSHA256; i == nil || *i != initialSHA256 {
		return semantic(KindMetadata, "", nil, "version %s is not a later version of the listing in manifest.json (%s)", manifestSHA256, initialSHA256)
	}
	return nil
}

// isSHA256 reports whether s is a SHA-256 as a version is named by: 64
// lowercase hex digits.
func isSHA256(s string) bool {
	return len(s) == 2*sha256.Size && strings.Trim(s, "0123456789abcdef") == ""
}

// digest is the lowercase hex SHA-256 of b.
func digest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}
