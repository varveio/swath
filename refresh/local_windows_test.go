// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/refresh"
	"github.com/varveio/swath/source/local"
)

// TestLocalUnsupportedOnWindows: on Windows a local source opens, but
// takes no refresh yet: Prepare is listing.ErrUnsupported and writes
// nothing into the listing's directory. Buckets take one
// (TestPrepareBucketMatchesFreshListing).
func TestLocalUnsupportedOnWindows(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	dir, err := local.Open(openWindowsRoot(t, root))
	if err != nil {
		t.Fatalf("local.Open: %v", err)
	}
	defer dir.Close()

	_, err = refresh.Prepare(context.Background(), refresh.Request{Source: dir, DatasetDir: ds,
		BaseManifestSHA256: strings.Repeat("0", 64), Prefix: []byte("f/"), MaxRowBytes: 1 << 20})
	if !errors.Is(err, listing.ErrUnsupported) {
		t.Errorf("Prepare of a local source: %v, want listing.ErrUnsupported", err)
	}
	assertNoVersion(t, ds)
}

// openWindowsRoot opens the directory at path as local.Open asks a
// program to on Windows.
func openWindowsRoot(t *testing.T, path string) *os.File {
	t.Helper()
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	h, err := windows.CreateFile(name, windows.FILE_GENERIC_READ,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		t.Fatal(err)
	}
	f := os.NewFile(uintptr(h), path)
	t.Cleanup(func() { f.Close() })
	return f
}
