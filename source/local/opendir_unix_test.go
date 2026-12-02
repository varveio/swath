// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package local_test

import (
	"os"
	"path/filepath"
	"testing"

	"github.com/varveio/swath/source/local"
)

func TestOpenDirectorySearchOnlyAncestor(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root can read a search-only directory")
	}
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	parent := filepath.Join(base, "parent")
	child := filepath.Join(parent, "child")
	if err := os.MkdirAll(child, 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.Chmod(parent, 0o100); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() {
		if err := os.Chmod(parent, 0o700); err != nil {
			t.Error(err)
		}
	})

	checkDirectoryOpen(t, local.OpenDirectory, t.Context(), child, nil)
	checkDirectoryOpen(t, local.OpenDirectory, t.Context(), parent, os.ErrPermission)
	checkDirectoryOpen(t, local.OpenSearchDirectory, t.Context(), parent, nil)
}

func TestOpenDirectoryReadDirEntryInfo(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	dir := filepath.Join(base, "target")
	if err := os.Mkdir(dir, 0o700); err != nil {
		t.Fatal(err)
	}
	const contents = "directory entry"
	if err := os.WriteFile(filepath.Join(dir, "entry"), []byte(contents), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Chdir(t.TempDir())

	f, err := local.OpenDirectory(t.Context(), dir)
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	entries, err := f.ReadDir(-1)
	if err != nil {
		t.Fatal(err)
	}
	if len(entries) != 1 || entries[0].Name() != "entry" {
		t.Fatalf("ReadDir = %v, want one entry named entry", entries)
	}
	info, err := entries[0].Info()
	if err != nil {
		t.Fatalf("entry.Info: %v", err)
	}
	if info.Name() != "entry" || info.Size() != int64(len(contents)) {
		t.Fatalf("entry.Info = %q (%d bytes), want entry (%d bytes)", info.Name(), info.Size(), len(contents))
	}
}
