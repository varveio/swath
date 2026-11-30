// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"context"
	"crypto/rand"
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
// installs it as patches/<sha256>.parquet in root (install), the
// directory and root synced after. It returns the part as a replacement
// for a manifest: the zero Replacement when there are no rows.
func writePart(ctx context.Context, root *os.Root, rows []localfs.Row) (seekparquet.Replacement, error) {
	if len(rows) == 0 {
		return seekparquet.Replacement{}, nil
	}
	dir, err := subdir(root, partDir)
	if err != nil {
		return seekparquet.Replacement{}, err
	}
	defer dir.Close()
	tmp, f, err := createTemp(dir, ".part-")
	if err != nil {
		return seekparquet.Replacement{}, err
	}
	defer dir.Remove(tmp)

	part, err := parquetout.WriteFile(ctx, f, &localfs.Schema, rows) // syncs and closes f
	if err != nil {
		return seekparquet.Replacement{}, fmt.Errorf("refresh: %w", err)
	}

	name := part.SHA256 + ".parquet"
	if err := install(dir, tmp, name, part.SHA256); err != nil {
		return seekparquet.Replacement{}, err
	}
	if err := syncDirs(root, partDir); err != nil {
		return seekparquet.Replacement{}, fmt.Errorf("refresh: sync after %s: %w", name, err)
	}
	return seekparquet.Replacement{Path: path.Join(partDir, name), SHA256: part.SHA256}, nil
}

// writeManifest installs b as manifests/<sha256>.json in root (install)
// through a synced temporary file, the directory and root synced after,
// and returns its SHA-256.
func writeManifest(ctx context.Context, root *os.Root, b []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	dir, err := subdir(root, manifestDir)
	if err != nil {
		return "", err
	}
	defer dir.Close()
	tmp, f, err := createTemp(dir, ".manifest-")
	if err != nil {
		return "", err
	}
	defer dir.Remove(tmp)

	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return "", fmt.Errorf("refresh: %w", err)
	}

	sum := sha256.Sum256(b)
	digest := hex.EncodeToString(sum[:])
	name := digest + ".json"
	if err := install(dir, tmp, name, digest); err != nil {
		return "", err
	}
	if err := syncDirs(root, manifestDir); err != nil {
		return "", fmt.Errorf("refresh: sync after %s: %w", name, err)
	}
	return digest, nil
}

// subdir is the directory name in root, made if missing, as a root of its
// own. A name that is not a directory, a symbolic link included, is
// refused: what a refresh writes stays in root's own directories.
func subdir(root *os.Root, name string) (*os.Root, error) {
	if err := root.Mkdir(name, 0o755); err != nil && !errors.Is(err, fs.ErrExist) {
		return nil, fmt.Errorf("refresh: %w", err)
	}
	info, err := root.Lstat(name)
	if err != nil {
		return nil, fmt.Errorf("refresh: %w", err)
	}
	if !info.IsDir() {
		return nil, fmt.Errorf("refresh: %s in the dataset directory is not a directory (%s)", name, info.Mode().Type())
	}
	dir, err := root.OpenRoot(name)
	if err != nil {
		return nil, fmt.Errorf("refresh: %w", err)
	}
	return dir, nil
}

// createTemp creates a new file in dir named prefix, random hex digits
// and ".tmp", readable by all, and returns its name and the file open for
// writing. The caller removes it.
func createTemp(dir *os.Root, prefix string) (string, *os.File, error) {
	for range 10 {
		var b [8]byte
		rand.Read(b[:])
		name := prefix + hex.EncodeToString(b[:]) + ".tmp"
		f, err := dir.OpenFile(name, os.O_RDWR|os.O_CREATE|os.O_EXCL, 0o644)
		if errors.Is(err, fs.ErrExist) {
			continue
		}
		if err != nil {
			return "", nil, fmt.Errorf("refresh: %w", err)
		}
		return name, f, nil
	}
	return "", nil, errors.New("refresh: no free temporary name")
}

// install gives tmp, a synced file in dir whose bytes have the SHA-256
// sum, the name name, without replacing anything there: a hard link, which
// fails when the name exists. A file already at name must be a regular
// file whose bytes have the same SHA-256, checked on one descriptor that
// is then synced, since the call that linked it may not have finished; else
// install fails with an error that matches fs.ErrExist. The caller removes
// tmp.
func install(dir *os.Root, tmp, name, sum string) error {
	err := dir.Link(tmp, name)
	if errors.Is(err, fs.ErrExist) {
		err = holds(dir, name, sum)
	}
	if err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	return nil
}

// holds checks that name in dir is a regular file whose bytes have the
// SHA-256 sum, reading it through one descriptor, which it then syncs.
func holds(dir *os.Root, name, sum string) error {
	f, err := openRegular(dir, name)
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
	return f.Sync()
}

// openRegular opens name in dir to read it, refusing anything but a
// regular file, before the open (a FIFO would block it) and on the
// descriptor it opened, as fs.ErrExist.
func openRegular(dir *os.Root, name string) (*os.File, error) {
	if info, err := dir.Lstat(name); err != nil {
		return nil, err
	} else if !info.Mode().IsRegular() {
		return nil, fmt.Errorf("%s: %w and is not a regular file", name, fs.ErrExist)
	}
	f, err := dir.Open(name)
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err == nil && !info.Mode().IsRegular() {
		err = fmt.Errorf("%s: %w and is not a regular file", name, fs.ErrExist)
	}
	if err != nil {
		f.Close()
		return nil, err
	}
	return f, nil
}

// syncDirs syncs the directory name in root, then root.
func syncDirs(root *os.Root, name string) error {
	return errors.Join(dataset.SyncDirIn(root, name), dataset.SyncDirIn(root, "."))
}

// rootSource is a dataset directory held as root, as a seekparquet.Source:
// every file is opened through root and must be a regular file, or it is
// reported as not existing, as seekparquet.OpenDir reports it.
type rootSource struct {
	root *os.Root
}

// Open opens the file at the slash-separated path name under the root.
func (s rootSource) Open(ctx context.Context, name string) (seekparquet.SourceFile, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	f, err := openRegular(s.root, filepath.FromSlash(name))
	if errors.Is(err, fs.ErrExist) {
		err = fmt.Errorf("%s: %w: not a regular file", name, fs.ErrNotExist)
	}
	if err != nil {
		return nil, err
	}
	info, err := f.Stat()
	if err != nil {
		f.Close()
		return nil, err
	}
	return sourceFile{f, info.Size()}, nil
}

// sourceFile is an open file of a rootSource and its size.
type sourceFile struct {
	*os.File
	size int64
}

// Size is the file's size when it was opened.
func (f sourceFile) Size() int64 { return f.size }
