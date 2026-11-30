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
	"os"
	"path"
	"sync"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
)

// The directories under a listing's root that hold what a refresh
// writes, each file named by the SHA-256 of its bytes.
const (
	partDir     = "patches"
	manifestDir = "manifests"
)

// staging is where one preparation's parts are written before their
// bytes name them: temporary files of its own in the listing's patches
// directory, ".part-<call>-<n>.tmp", which no other call names. The
// preparation removes them when it returns (remove), and Prune removes
// those a crash left. The directory is made when the first part is.
type staging struct {
	root *dataset.Dir
	call string // random, the preparation's own

	// mu guards the directory and the files made, which a router's
	// encoders ask for concurrently.
	mu    sync.Mutex
	dir   *dataset.Sub
	names []string
}

// newStaging is a staging in the listing's directory d, with nothing made.
func newStaging(d *dataset.Dir) *staging {
	var b [8]byte
	rand.Read(b[:])
	return &staging{root: d, call: hex.EncodeToString(b[:])}
}

// staged is a part's file in a staging, as the part router's writer
// writes it, under the name the router gives the part (its ordinal's).
type staged struct {
	*os.File
	name string
}

func (s staged) Name() string     { return s.name }
func (s staged) Identity() string { return "" }

// create makes the staging's next temporary file, for the part a router
// names name, and returns the file's own name with it.
func (st *staging) create(name string) (staged, string, error) {
	st.mu.Lock()
	defer st.mu.Unlock()

	if st.dir == nil {
		dir, err := st.root.Sub(partDir, true)
		if err != nil {
			return staged{}, "", fmt.Errorf("refresh: %w", err)
		}
		st.dir = dir
	}
	tmp := fmt.Sprintf(".part-%s-%d.tmp", st.call, len(st.names))
	f, err := st.dir.Create(tmp)
	if err != nil {
		return staged{}, "", fmt.Errorf("refresh: %w", err)
	}
	st.names = append(st.names, tmp)
	return staged{File: f, name: name}, tmp, nil
}

// install gives the staged part p, written to the temporary file tmp, the
// name patches/<sha256>.parquet (dataset.Sub.Install: created if absent,
// never replaced; a file already there must hold the same bytes, else the
// error matches fs.ErrExist) and returns it as a manifest's replacement
// file.
func (st *staging) install(tmp string, p dataset.Part) (seekparquet.Replacement, error) {
	st.mu.Lock()
	defer st.mu.Unlock()

	name := p.SHA256 + ".parquet"
	if err := st.dir.Install(tmp, name, p.SHA256); err != nil {
		return seekparquet.Replacement{}, fmt.Errorf("refresh: %w", err)
	}
	return seekparquet.Replacement{Path: path.Join(partDir, name), SHA256: p.SHA256}, nil
}

// remove removes the staging's temporary files and closes its directory.
func (st *staging) remove() {
	st.mu.Lock()
	defer st.mu.Unlock()

	for _, name := range st.names {
		st.dir.Remove(name)
	}
	st.dir.Close()
}

// writeManifest installs b as manifests/<sha256>.json in d
// (dataset.Sub.Install) through a synced temporary file and returns its
// SHA-256.
func writeManifest(ctx context.Context, d *dataset.Dir, b []byte) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	dir, err := d.Sub(manifestDir, true)
	if err != nil {
		return "", fmt.Errorf("refresh: %w", err)
	}
	defer dir.Close()

	var r [8]byte
	rand.Read(r[:])
	tmp := ".manifest-" + hex.EncodeToString(r[:]) + ".tmp"
	f, err := dir.Create(tmp)
	if err != nil {
		return "", fmt.Errorf("refresh: %w", err)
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
	if err := dir.Install(tmp, digest+".json", digest); err != nil {
		return "", fmt.Errorf("refresh: %w", err)
	}
	return digest, nil
}
