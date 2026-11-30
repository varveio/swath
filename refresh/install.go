// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path"
	"path/filepath"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/source/localfs"
)

// The directories under a listing's root that hold what a refresh
// writes, each file named by the SHA-256 of its bytes.
const (
	partDir     = "patches"
	manifestDir = "manifests"
)

// writePart writes rows, in key order, as one part of a local listing and
// installs it as patches/<sha256>.parquet under root (install), the
// directory and root synced after. It returns the part as a replacement
// for a manifest: the zero Replacement when there are no rows.
func writePart(ctx context.Context, root string, rows []localfs.Row) (seekparquet.Replacement, error) {
	if len(rows) == 0 {
		return seekparquet.Replacement{}, nil
	}
	dir := filepath.Join(root, partDir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return seekparquet.Replacement{}, fmt.Errorf("refresh: %w", err)
	}
	f, err := os.CreateTemp(dir, ".part-*.tmp")
	if err != nil {
		return seekparquet.Replacement{}, fmt.Errorf("refresh: %w", err)
	}
	tmp := f.Name()
	defer os.Remove(tmp)

	if err := f.Chmod(0o644); err != nil {
		f.Close()
		return seekparquet.Replacement{}, fmt.Errorf("refresh: %w", err)
	}
	part, err := parquetout.WriteFile(ctx, f, &localfs.Schema, rows) // syncs and closes f
	if err != nil {
		return seekparquet.Replacement{}, fmt.Errorf("refresh: %w", err)
	}

	name := part.SHA256 + ".parquet"
	if err := install(tmp, filepath.Join(dir, name), part.SHA256); err != nil {
		return seekparquet.Replacement{}, err
	}
	if err := errors.Join(dataset.SyncDir(dir), dataset.SyncDir(root)); err != nil {
		return seekparquet.Replacement{}, fmt.Errorf("refresh: sync after %s: %w", name, err)
	}
	return seekparquet.Replacement{Path: path.Join(partDir, name), SHA256: part.SHA256}, nil
}

// writeManifest installs b as manifests/<sha256>.json under root (install)
// through a synced temporary file, the directory and root synced after,
// and returns its SHA-256.
func writeManifest(ctx context.Context, root string, b []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	dir := filepath.Join(root, manifestDir)
	tmp, err := writeTemp(dir, ".manifest-*.tmp", b)
	if err != nil {
		return "", err
	}
	defer os.Remove(tmp)

	sum := sha256.Sum256(b)
	digest := hex.EncodeToString(sum[:])
	name := digest + ".json"
	if err := install(tmp, filepath.Join(dir, name), digest); err != nil {
		return "", err
	}
	if err := errors.Join(dataset.SyncDir(dir), dataset.SyncDir(root)); err != nil {
		return "", fmt.Errorf("refresh: sync after %s: %w", name, err)
	}
	return digest, nil
}

// writeTemp writes b to a new temporary file in dir, made if missing,
// named by pattern (os.CreateTemp), synced and closed, and returns its
// path. The caller removes it.
func writeTemp(dir, pattern string, b []byte) (string, error) {
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return "", fmt.Errorf("refresh: %w", err)
	}
	f, err := os.CreateTemp(dir, pattern)
	if err != nil {
		return "", fmt.Errorf("refresh: %w", err)
	}

	_, err = f.Write(b)
	if err == nil {
		err = f.Chmod(0o644)
	}
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		os.Remove(f.Name())
		return "", fmt.Errorf("refresh: %w", err)
	}
	return f.Name(), nil
}

// install gives tmp, a synced file whose bytes have the SHA-256 sum, the
// name name, without replacing anything there: a hard link, which fails
// when the name exists. A file already at name must be a regular file
// whose bytes have the same SHA-256, or install fails with an error that
// matches fs.ErrExist. Every file a refresh names was synced before it was
// linked, so a name another call installed is as durable as this call's
// once the directory is synced. The caller removes tmp.
func install(tmp, name, sum string) error {
	err := os.Link(tmp, name)
	if errors.Is(err, fs.ErrExist) {
		err = holds(name, sum)
	}
	if err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	return nil
}

// holds checks that name is a regular file whose bytes have the SHA-256
// sum.
func holds(name, sum string) error {
	info, err := os.Lstat(name)
	if err != nil {
		return err
	}
	if !info.Mode().IsRegular() {
		return fmt.Errorf("%s: %w and is not a regular file", name, fs.ErrExist)
	}
	f, err := os.Open(name)
	if err != nil {
		return err
	}
	defer f.Close()

	h := sha256.New()
	if _, err := io.Copy(h, f); err != nil {
		return err
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != sum {
		return fmt.Errorf("%s: %w with other bytes (sha256 %s)", name, fs.ErrExist, got)
	}
	return nil
}
