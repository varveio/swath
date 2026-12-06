// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package localfs

import (
	"io/fs"
	"os"
)

// readDir reads the directory f whole (os.File.ReadDir). Windows reads it
// itself, to keep each entry's space on disk and file ID.
func readDir(f *os.File) ([]fs.DirEntry, error) { return f.ReadDir(-1) }

// fillRoot: a file root's lstat has every stat column here.
func fillRoot(string, Fields, *Entry, *Stats) error { return nil }

// dirBlocks: a directory's stat has its own blocks here.
const dirBlocks = false

func fillDirBlocks(string, *Entry, *Stats) {}

// handleLinks: no tier opens each entry here; the stat tier reads its
// link count (New refuses the links tier).
const handleLinks = false

func fillLinks(string, *Entry, *Stats) error { return nil }
