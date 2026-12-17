// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package dataset

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"strings"

	"github.com/varveio/swath/internal/faults"
)

// heldFileError adds the Windows sharing-violation advice after rename retries expire.
func heldFileError(err error) error {
	return fmt.Errorf("%w (another program may hold it, or a file in it, open: close that program and run again)", err)
}

// Durability is what a replacement (Replace) promises after a crash.
type Durability int

const (
	// Atomic: a reader sees the old file or the new one, never a torn one;
	// a power loss may still lose the replacement (no sync). For files
	// rewritten as they go: progress.json.
	Atomic Durability = iota
	// Durable: Atomic, and once Replace returns the new file survives a
	// power loss (the file is synced before the rename, its directory
	// after). For commits, checkpoints and outcomes: the manifest,
	// run.json, error.json (read by journal.Witness), the run report.
	Durable
)

// Replace replaces path with data through a temporary file of its own
// beside it (TempOf), so concurrent writers of one path never share or
// remove each other's temporary file, and a failed write leaves the old
// file and no temporary one. Writes and syncs go through faults.
func Replace(path string, data []byte, d Durability) error {
	p, err := NewPending(path)
	if err != nil {
		return err
	}
	if _, err := p.Write(data); err != nil {
		p.Abort()
		return err
	}
	return p.Commit(d)
}

// Pending is a replacement written as it goes (a streamed text output):
// the temporary file beside the target (TempOf) takes the writes; Commit
// installs it as Replace does, Abort removes it and leaves the target as
// it was.
type Pending struct {
	path, tmp string
	f         *os.File
}

// NewPending creates the temporary file for a replacement of path.
func NewPending(path string) (*Pending, error) {
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*.tmp")
	if err != nil {
		return nil, WriteError(path, err)
	}
	return &Pending{path: path, tmp: f.Name(), f: f}, nil
}

// WriteError is the failure to write the file path, err that of a file
// or directory of swath's own beside it (a temporary file, a text output's
// scratch directory): the name of that, which the user never gave, is
// left out, and the file and its directory named.
func WriteError(path string, err error) error {
	if pe := (*fs.PathError)(nil); errors.As(err, &pe) {
		err = pe.Err
	}
	return fmt.Errorf("write %s in %s: %w", filepath.Base(path), filepath.Dir(path), err)
}

// Temp is the temporary file's path.
func (p *Pending) Temp() string { return p.tmp }

// Write writes to the temporary file (through faults).
func (p *Pending) Write(b []byte) (int, error) {
	n, err := faults.Write(p.f, b)
	if err != nil {
		err = fmt.Errorf("write %s: %w", filepath.Base(p.path), err)
	}
	return n, err
}

// Commit installs the temporary file as the target, with durability d. A
// directory sync that fails after the rename returns its error with the
// new, complete file in place, visible but not proven durable: the caller
// takes the replacement as failed (a run whose manifest sync fails exits
// nonzero, and swath resume then finds the dataset committed; an outcome
// file is reported unrecorded).
func (p *Pending) Commit(d Durability) error {
	return p.CommitContext(context.Background(), d)
}

// CommitContext is Commit, unless ctx is stopped before the rename (each
// of renameFile's retries included): the temporary file is then removed,
// the target left as it was, and the stop's cause returned as it is.
func (p *Pending) CommitContext(ctx context.Context, d Durability) error {
	name := filepath.Base(p.path)
	var err error
	if d == Durable {
		err = faults.Sync(p.f)
	}
	if err = errors.Join(err, p.f.Chmod(0o644), p.f.Close()); err != nil {
		os.Remove(p.tmp)
		return fmt.Errorf("write %s: %w", name, err)
	}
	stop := func() error { return context.Cause(ctx) }
	if err := renameFileUnless(p.tmp, p.path, stop); err != nil {
		os.Remove(p.tmp)
		if cause := context.Cause(ctx); cause != nil && errors.Is(err, cause) {
			return cause
		}
		return fmt.Errorf("commit %s: %w", name, err)
	}
	if d == Durable {
		if err := syncDir(filepath.Dir(p.path)); err != nil {
			return fmt.Errorf("sync after %s: %w", name, err)
		}
	}
	return nil
}

// Abort removes the temporary file; the target stays as it was.
func (p *Pending) Abort() {
	p.f.Close()
	os.Remove(p.tmp)
}

// ReplaceJSON is Replace with v as indented JSON (HTML characters kept).
func ReplaceJSON(path string, v any, d Durability) error {
	b, err := EncodeJSON(v)
	if err != nil {
		return fmt.Errorf("encode %s: %w", filepath.Base(path), err)
	}
	return Replace(path, b, d)
}

// EncodeJSON is v as ReplaceJSON writes it: indented, HTML characters kept,
// a final newline.
func EncodeJSON(v any) ([]byte, error) {
	var b bytes.Buffer
	enc := json.NewEncoder(&b)
	enc.SetEscapeHTML(false)
	enc.SetIndent("", "  ")
	if err := enc.Encode(v); err != nil {
		return nil, err
	}
	return b.Bytes(), nil
}

// TempOf reports whether base (a file name) is a temporary file of
// Replace for the file named name.
func TempOf(name, base string) bool {
	return strings.HasPrefix(base, "."+name+".") && strings.HasSuffix(base, ".tmp")
}
