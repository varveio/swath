// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package reader

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"
	"golang.org/x/sys/unix"
)

// TestOpenDirRefusesFIFOAtCurrent: a FIFO at CURRENT is opened non-blocking
// by openCurrentNoFollow and refused without waiting for a writer or falling
// back to manifest.json.
func TestOpenDirRefusesFIFOAtCurrent(t *testing.T) {
	ctx := context.Background()
	dir := writeDataset(t, s3Spec(), s3Rows(3))
	if err := unix.Mkfifo(filepath.Join(dir, seekparquet.CurrentName), 0o644); err != nil {
		t.Fatal(err)
	}

	d, err := OpenDir(ctx, dir, seekparquet.OpenOptions{})
	if d != nil {
		d.Close()
	}
	if !errors.Is(err, ErrMetadata) || !IsRefusal(err) {
		t.Errorf("OpenDir with FIFO at CURRENT: %v, want refusal ErrMetadata", err)
	}
	if errors.Is(err, fs.ErrNotExist) {
		t.Errorf("OpenDir with FIFO at CURRENT wrapped fs.ErrNotExist: %v", err)
	}

	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	d, err = Open(ctx, rootSource{root}, seekparquet.OpenOptions{})
	if d != nil {
		d.Close()
	}
	if err == nil {
		t.Fatalf("Open with FIFO at CURRENT succeeded; fell back to manifest.json")
	}
	if errors.Is(err, fs.ErrNotExist) {
		t.Errorf("Open with FIFO at CURRENT wrapped fs.ErrNotExist: %v", err)
	}
}
