// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh_test

import (
	"os"
	"testing"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/source"
	"github.com/varveio/swath/source/local"
)

// openSource opens the directory at root as a local source, held as
// local.Open asks a program to hold it.
func openSource(t *testing.T, root string) *source.Source {
	t.Helper()
	src, err := local.Open(openWindowsRoot(t, root))
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() })
	return src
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

// bindSocketOrSkip skips the rest of the test: its socket cases run on
// Linux and macOS.
func bindSocketOrSkip(t *testing.T, p string) {
	t.Skip("no Unix-domain socket is bound on Windows")
}
