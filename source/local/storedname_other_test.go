// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package local_test

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source/local"
)

// TestStoredNameUnsupported: outside Windows no handle alone gives a
// trustworthy stored name, so a file and a directory, each opened by the
// name it is stored under, are unsupported, not named from their path.
func TestStoredNameUnsupported(t *testing.T) {
	dir := t.TempDir()
	file := filepath.Join(dir, "Foo.txt")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	for _, path := range []string{dir, file} {
		entry, err := os.Open(path)
		if err != nil {
			t.Fatal(err)
		}
		name, err := local.StoredName(t.Context(), entry)
		if name != "" || !errors.Is(err, listing.ErrUnsupported) {
			t.Errorf("StoredName(%s) = %q, %v, want ErrUnsupported", path, name, err)
		}
		if _, err := entry.Stat(); err != nil {
			t.Errorf("caller lost its handle: %v", err)
		}
		entry.Close()
	}
}
