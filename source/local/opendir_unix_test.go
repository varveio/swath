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
