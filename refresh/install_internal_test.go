// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package refresh

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"golang.org/x/sys/unix"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source/localfs"
)

// TestWritePartLeavesNothingOnFailure: a part the writer refuses, here for
// a link target longer than the schema holds, and a cancelled write leave
// no file under patches/.
func TestWritePartLeavesNothingOnFailure(t *testing.T) {
	link := row("a/link", localfs.KindSymlink)
	link.Data.LinkTarget, link.Data.Present = strings.Repeat("x", 5000), link.Data.Present|localfs.HasLink
	ds := t.TempDir()
	d := openDir(t, ds)
	s, rows := erased(row("a/", localfs.KindDir), link)
	if _, err := writePart(context.Background(), d, s, rows); err == nil {
		t.Fatal("writePart of an over-long link target succeeded")
	}
	assertEmpty(t, filepath.Join(ds, partDir))

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	s, rows = erased(row("a/", localfs.KindDir))
	if _, err := writePart(cancelled, d, s, rows); !errors.Is(err, context.Canceled) {
		t.Fatalf("writePart = %v, want context cancellation", err)
	}
	assertEmpty(t, filepath.Join(ds, partDir))
}

// TestInstallSyncsTheDirectoryItWrote: manifests/ moved aside and another
// directory put at its name between the link and the sync (a hold on
// afterLink) fails the install: the directory written is not the one the
// name reaches, so its digest would name nothing a reader finds.
func TestInstallSyncsTheDirectoryItWrote(t *testing.T) {
	ds := t.TempDir()
	d := openDir(t, ds)
	defer func() { afterLink = func(string, string) {} }()
	afterLink = func(dir, _ string) {
		if dir != manifestDir {
			return
		}
		if err := os.Rename(filepath.Join(ds, manifestDir), filepath.Join(ds, "aside")); err != nil {
			t.Error(err)
		}
		if err := os.Mkdir(filepath.Join(ds, manifestDir), 0o755); err != nil {
			t.Error(err)
		}
	}
	if _, err := writeManifest(context.Background(), d, []byte("{}")); err == nil {
		t.Fatal("an install into a directory moved aside succeeded")
	}
}

// TestHoldsRefusesAFIFO: a FIFO at a name being verified is refused on its
// descriptor at once; a blocking open would wait for a writer forever.
func TestHoldsRefusesAFIFO(t *testing.T) {
	ds := t.TempDir()
	d := openDir(t, ds)
	dir, err := d.child(partDir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	if err := unix.Mkfifo(filepath.Join(ds, partDir, "x.parquet"), 0o600); err != nil {
		t.Fatal(err)
	}

	done := make(chan error, 1)
	go func() { done <- holds(dir, "x.parquet", strings.Repeat("0", 64)) }()
	select {
	case err := <-done:
		if !errors.Is(err, fs.ErrExist) {
			t.Fatalf("holds on a FIFO: %v, want fs.ErrExist", err)
		}
	case <-time.After(10 * time.Second):
		// Unblock the open so the goroutine ends, then fail.
		if f, err := os.OpenFile(filepath.Join(ds, partDir, "x.parquet"), os.O_WRONLY, 0); err == nil {
			f.Close()
		}
		t.Fatal("holds blocked on a FIFO")
	}
}

// TestHoldsSameBytes: a regular file with the same bytes is accepted, one
// with others is refused (fs.ErrExist).
func TestHoldsSameBytes(t *testing.T) {
	ds := t.TempDir()
	d := openDir(t, ds)
	dir, err := d.child(partDir, true)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	if err := os.WriteFile(filepath.Join(ds, partDir, "x"), []byte("bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("bytes"))
	if err := holds(dir, "x", hex.EncodeToString(sum[:])); err != nil {
		t.Fatal(err)
	}
	if err := holds(dir, "x", strings.Repeat("0", 64)); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("other bytes: %v, want fs.ErrExist", err)
	}
}

func openDir(t *testing.T, path string) *datasetDir {
	t.Helper()
	d, err := openDatasetDir(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

// assertEmpty checks that dir holds nothing, a temporary file included.
func assertEmpty(t *testing.T, dir string) {
	t.Helper()
	names, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 0 {
		t.Fatalf("%s holds %v", dir, names)
	}
}

// row is a local row of kind with every stat value, zero but its time.
func row(key string, kind localfs.Kind) localfs.Row {
	return localfs.Row{Key: key, Data: localfs.Entry{Kind: kind, Mtime: 1_700_000_000_000_000, Present: localfs.HasStat}}
}

// erased is rows as a local listing's part writes them (schema.Erase).
func erased(rows ...localfs.Row) (*schema.Schema[schema.Ref], []schema.Row[schema.Ref]) {
	return schema.Erase(&localfs.Schema, rows)
}
