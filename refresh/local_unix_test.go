// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package refresh_test

import (
	"os"
	"syscall"
	"testing"

	"github.com/varveio/swath/source"
	"github.com/varveio/swath/source/local"
)

// openSource opens the directory at root as a local source, held as
// local.Open asks a program to hold it.
func openSource(t *testing.T, root string) *source.Source {
	t.Helper()
	dir, err := os.OpenFile(root, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dir.Close() })
	src, err := local.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() })
	return src
}

// bindSocketOrSkip leaves a Unix-domain socket's name at p.
func bindSocketOrSkip(t *testing.T, p string) {
	t.Helper()
	if err := bindSocket(t, p); err != nil {
		t.Fatal(err)
	}
}
