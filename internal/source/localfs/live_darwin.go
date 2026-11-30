// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"io"
	"os"
	"slices"
	"strings"
	"unicode"
	"unicode/utf8"

	"golang.org/x/sys/unix"
)

// readLevel calls add with each name the directory f holds and whether it
// is a directory. os.File.ReadDir types an entry the filesystem leaves
// untyped by a stat relative to f, never by a path, and a failure of that
// stat fails the read: APFS and HFS+ type every entry.
func readLevel(ctx context.Context, f *os.File, _ int, add func(name string, dir bool)) error {
	for {
		if err := ctx.Err(); err != nil {
			return err
		}
		ents, err := f.ReadDir(levelBatch)
		for _, e := range ents {
			add(e.Name(), e.IsDir())
		}
		if err == io.EOF {
			return nil
		}
		if err != nil {
			return readError(err)
		}
	}
}

// storesName reports whether the directory dir stores the name that
// resolved in it as name, byte for byte. APFS and HFS+ resolve a name in
// another Unicode normalization, and by default in another case, to the
// entry stored under its own spelling, and no call gives an entry's
// stored name by descriptor, so dir's names are read until name is among
// them: a directory's size in names, for each directory a lookup
// resolves. A name of ASCII bytes that are no letters has one spelling,
// and nothing is read for it. An error is the read's.
func storesName(ctx context.Context, dir int, name string) (bool, error) {
	if !strings.ContainsFunc(name, func(r rune) bool { return r >= utf8.RuneSelf || unicode.IsLetter(r) }) {
		return true, nil
	}
	fd, err := unix.Openat(dir, ".", unix.O_RDONLY|unix.O_DIRECTORY|unix.O_CLOEXEC, 0)
	if err != nil {
		return false, err
	}
	f := os.NewFile(uintptr(fd), "")
	defer f.Close()

	for {
		if err := ctx.Err(); err != nil {
			return false, err
		}
		names, err := f.Readdirnames(levelBatch)
		if slices.Contains(names, name) {
			return true, nil
		}
		if err == io.EOF {
			return false, nil
		}
		if err != nil {
			return false, err
		}
	}
}
