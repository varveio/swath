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
	"path/filepath"
	"runtime"
	"sync"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
)

// The directories under a listing's root that hold what a refresh
// writes, each file named by the SHA-256 of its bytes.
const (
	partDir     = "patches"
	manifestDir = "manifests"
)

// staging is where one preparation's parts are written before their
// bytes name them, and where its rows spill: temporary files of its own
// in the listing's patches directory, ".part-<call>-<n>.tmp", and one
// directory, ".part-<call>-spill.tmp", which no other call names. The
// preparation removes them when it returns (remove), and Prune removes
// those a crash left. The patches directory is made when the first of
// them is.
type staging struct {
	root *dataset.Dir
	path string // the dataset directory's pathname, for the spill alone
	call string // random, the preparation's own

	// mu guards the directory and the files made, which a router's
	// encoders ask for concurrently.
	mu    sync.Mutex
	dir   *dataset.Sub
	names []string
}

// newStaging is a staging in the listing's directory d, opened at path,
// with nothing made.
func newStaging(d *dataset.Dir, path string) *staging {
	var b [8]byte
	rand.Read(b[:])
	return &staging{root: d, path: path, call: hex.EncodeToString(b[:])}
}

// open opens the patches directory, made first if it is not there; mu
// held.
func (st *staging) open() error {
	if st.dir != nil {
		return nil
	}
	dir, err := st.root.Sub(partDir, true)
	if err != nil {
		return fmt.Errorf("%w: %w", errStaging, err)
	}
	st.dir = dir
	return nil
}

// spill makes the preparation's spill directory, through the patches
// directory it holds, and returns a pathname for it, which the order
// stage reaches it by, with the check it makes before each use
// (order.Options.SpillVerify).
//
// The pathname is the dataset directory's as the system resolves it
// (resolved), not as its text reads: a pathname through a symbolic link
// and "..", as given, names another directory once it is cleaned, as the
// order stage cleans the pathnames it joins. The check holds it to the
// directory the preparation opened: it must still name that directory,
// and patches the directory opened in it, so nothing spills into what
// took either name since. The directory is one of the staging's
// temporary names, which remove removes.
func (st *staging) spill() (string, func() error, error) {
	st.mu.Lock()
	defer st.mu.Unlock()

	if err := st.open(); err != nil {
		return "", nil, err
	}
	base, err := resolved(st.path)
	if err == nil {
		err = st.dir.Mkdir(st.spillName())
	}
	if err != nil {
		return "", nil, fmt.Errorf("%w: the spill directory: %w", errStaging, err)
	}
	verify := func() error {
		err := st.root.Held(base)
		if err == nil {
			err = st.dir.Held()
		}
		if err != nil {
			return fmt.Errorf("%w: the spill directory: %w", errStaging, err)
		}
		return nil
	}
	return filepath.Join(base, partDir, st.spillName()), verify, nil
}

// resolved is the absolute pathname of the directory path names, with no
// symbolic link and no ".." in it, so that cleaning it, or joining a name
// to it, names what the system resolves. On Windows the system itself
// resolves a pathname's ".." by its text, before any link, so the
// absolute pathname is that already.
func resolved(path string) (string, error) {
	if runtime.GOOS != "windows" {
		real, err := filepath.EvalSymlinks(path)
		if err != nil {
			return "", err
		}
		path = real
	}
	return filepath.Abs(path)
}

// spillName is the spill directory's name in patches.
func (st *staging) spillName() string { return ".part-" + st.call + "-spill.tmp" }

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

	if err := st.open(); err != nil {
		return staged{}, "", err
	}
	tmp := fmt.Sprintf(".part-%s-%d.tmp", st.call, len(st.names))
	f, err := st.dir.Create(tmp)
	if err != nil {
		return staged{}, "", fmt.Errorf("refresh: %w", err)
	}
	st.names = append(st.names, tmp)
	return staged{File: f, name: name}, tmp, nil
}

// install gives the staged part whose bytes, written to the temporary
// file tmp, have the SHA-256 sum the name patches/<sum>.parquet
// (dataset.Sub.Install: created if absent, never replaced; a file already
// there must hold the same bytes, else the error matches fs.ErrExist) and
// returns it as a manifest's replacement file.
func (st *staging) install(tmp, sum string) (seekparquet.Replacement, error) {
	st.mu.Lock()
	defer st.mu.Unlock()

	name := sum + ".parquet"
	if err := st.dir.Install(tmp, name, sum); err != nil {
		return seekparquet.Replacement{}, fmt.Errorf("refresh: %w", err)
	}
	return seekparquet.Replacement{Path: path.Join(partDir, name), SHA256: sum}, nil
}

// remove removes the staging's temporary files and its spill directory,
// and closes the patches directory.
func (st *staging) remove() {
	st.mu.Lock()
	defer st.mu.Unlock()

	if st.dir == nil {
		return
	}
	for _, name := range st.names {
		st.dir.Remove(name)
	}
	st.dir.RemoveAll(st.spillName())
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
		err = faults.Sync(f)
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
