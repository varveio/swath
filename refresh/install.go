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

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/schema"
)

// The directories under a listing's root that hold what a refresh
// writes, each file named by the SHA-256 of its bytes.
const (
	partDir     = "patches"
	manifestDir = "manifests"
)

// afterLink runs after install links a file, before its directory is
// synced. Tests replace it to change the dataset directory at that point.
var afterLink = func(dir, name string) {}

// writePart writes rows, in key order, as one part of a listing of schema
// s (an erased one: schema.Erase) and installs it as
// patches/<sha256>.parquet in d (install). It returns the part as a
// replacement for a manifest: the zero Replacement when there are no rows.
func writePart(ctx context.Context, d *datasetDir, s *schema.Schema[schema.Ref], rows []schema.Row[schema.Ref]) (seekparquet.Replacement, error) {
	if len(rows) == 0 {
		return seekparquet.Replacement{}, nil
	}
	dir, err := d.child(partDir, true)
	if err != nil {
		return seekparquet.Replacement{}, err
	}
	defer dir.Close()
	tmp, f, err := createTemp(dir, ".part-")
	if err != nil {
		return seekparquet.Replacement{}, err
	}
	defer dir.remove(tmp)

	part, err := parquetout.WriteFile(ctx, f, s, rows) // syncs and closes f
	if err != nil {
		return seekparquet.Replacement{}, fmt.Errorf("refresh: %w", err)
	}

	name := part.SHA256 + ".parquet"
	if err := install(dir, tmp, name, part.SHA256); err != nil {
		return seekparquet.Replacement{}, err
	}
	return seekparquet.Replacement{Path: path.Join(partDir, name), SHA256: part.SHA256}, nil
}

// writeManifest installs b as manifests/<sha256>.json in d (install)
// through a synced temporary file and returns its SHA-256.
func writeManifest(ctx context.Context, d *datasetDir, b []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	dir, err := d.child(manifestDir, true)
	if err != nil {
		return "", err
	}
	defer dir.Close()
	tmp, f, err := createTemp(dir, ".manifest-")
	if err != nil {
		return "", err
	}
	defer dir.remove(tmp)

	_, err = f.Write(b)
	if err == nil {
		err = f.Sync()
	}
	if err = errors.Join(err, f.Close()); err != nil {
		return "", fmt.Errorf("refresh: %w", err)
	}

	sum := sha256.Sum256(b)
	digest := hex.EncodeToString(sum[:])
	if err := install(dir, tmp, digest+".json", digest); err != nil {
		return "", err
	}
	return digest, nil
}

// createTemp creates a new file in dir named prefix, random hex digits
// and ".tmp", readable by all, and returns its name and the file open for
// writing. The caller removes it.
func createTemp(dir *childDir, prefix string) (string, *os.File, error) {
	for range 10 {
		var b [8]byte
		rand.Read(b[:])
		name := prefix + hex.EncodeToString(b[:]) + ".tmp"
		f, err := dir.create(name)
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
// install fails with an error that matches fs.ErrExist. Then dir is synced
// through its own descriptor, checked to be still the directory at its
// name in the dataset directory, and the dataset directory synced
// (childDir.sync). The caller removes tmp.
func install(dir *childDir, tmp, name, sum string) error {
	err := dir.link(tmp, name)
	if errors.Is(err, fs.ErrExist) {
		err = holds(dir, name, sum)
	}
	if err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	afterLink(dir.name, name)
	if err := dir.sync(); err != nil {
		return fmt.Errorf("refresh: sync after %s: %w", name, err)
	}
	return nil
}

// holds checks that name in dir is a regular file whose bytes have the
// SHA-256 sum, reading it through one descriptor (childDir.open), which it
// then syncs.
func holds(dir *childDir, name, sum string) error {
	f, err := dir.open(name)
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

// sourceFile is an open file of a dataset directory and its size, as a
// seekparquet.SourceFile.
type sourceFile struct {
	*os.File
	size int64
}

// Size is the file's size when it was opened.
func (f sourceFile) Size() int64 { return f.size }
