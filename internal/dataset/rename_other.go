// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package dataset

import (
	"os"
	"runtime"

	"golang.org/x/sys/unix"
)

// renameFile renames old to new, replacing new (an atomic replacement).
func renameFile(old, new string) error { return renameFileUnless(old, new, nil) }

// renameFileUnless is renameFile, unless stop (nil: none) returns an
// error just before the rename: that error, with nothing renamed.
func renameFileUnless(old, new string, stop func() error) error {
	if stop != nil {
		if err := stop(); err != nil {
			return err
		}
	}
	return os.Rename(old, new)
}

// renameInRoot renames oldname to newname inside r, replacing newname.
func renameInRoot(r *os.Root, oldname, newname string) error { return r.Rename(oldname, newname) }

// renameBetweenDirs renames a single entry name directly from held directory
// handle src to held directory handle dst using renameat(2), never
// re-resolving any parent directory path component.
func renameBetweenDirs(src, dst *os.Root, srcName, dstName string) error {
	sf, err := src.Open(".")
	if err != nil {
		return err
	}
	defer sf.Close()
	df, err := dst.Open(".")
	if err != nil {
		return err
	}
	defer df.Close()
	err = unix.Renameat(int(sf.Fd()), srcName, int(df.Fd()), dstName)
	runtime.KeepAlive(sf)
	runtime.KeepAlive(df)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: srcName, New: dstName, Err: err}
	}
	return nil
}
