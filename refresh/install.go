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
	"io/fs"
	"os"
	"path"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/parquetout"
	"github.com/varveio/swath/internal/schema"
)

// The directories under a listing's root that hold what a refresh
// writes, each file named by the SHA-256 of its bytes.
const (
	partDir     = "patches"
	manifestDir = "manifests"
)

// writePart writes rows, in key order, as one part of a listing of schema
// s (an erased one: schema.Erase) and installs it as
// patches/<sha256>.parquet in d (install). It returns the part as a
// replacement for a manifest: the zero Replacement when there are no rows.
func writePart(ctx context.Context, d *dataset.Dir, s *schema.Schema[schema.Ref], rows []schema.Row[schema.Ref]) (seekparquet.Replacement, error) {
	if len(rows) == 0 {
		return seekparquet.Replacement{}, nil
	}
	dir, err := d.Sub(partDir, true)
	if err != nil {
		return seekparquet.Replacement{}, fmt.Errorf("refresh: %w", err)
	}
	defer dir.Close()
	tmp, f, err := createTemp(dir, ".part-")
	if err != nil {
		return seekparquet.Replacement{}, err
	}
	defer dir.Remove(tmp)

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
func writeManifest(ctx context.Context, d *dataset.Dir, b []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	dir, err := d.Sub(manifestDir, true)
	if err != nil {
		return "", fmt.Errorf("refresh: %w", err)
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
	if err := install(dir, tmp, digest+".json", digest); err != nil {
		return "", err
	}
	return digest, nil
}

// createTemp creates a new file in dir named prefix, random hex digits
// and ".tmp", readable by all, and returns its name and the file open for
// writing. The caller removes it.
func createTemp(dir *dataset.Sub, prefix string) (string, *os.File, error) {
	for range 10 {
		var b [8]byte
		rand.Read(b[:])
		name := prefix + hex.EncodeToString(b[:]) + ".tmp"
		f, err := dir.Create(name)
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
// sum, the name name and makes it durable, never replacing a file there
// (dataset.Sub.Install): a file already at name must have the same
// bytes, else the error matches fs.ErrExist. The caller removes tmp.
func install(dir *dataset.Sub, tmp, name, sum string) error {
	if err := dir.Install(tmp, name, sum); err != nil {
		return fmt.Errorf("refresh: %w", err)
	}
	return nil
}
