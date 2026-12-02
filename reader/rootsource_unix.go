// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package reader

import (
	"errors"
	"io/fs"
	"os"
	"runtime"
	"syscall"

	seekparquet "github.com/varveio/seekparquet/go"
	"golang.org/x/sys/unix"
)

// openFlags open a file read-only and without blocking, so that opening a
// FIFO put in a file's place does not wait for a writer.
const openFlags = os.O_RDONLY | syscall.O_NONBLOCK

// openCurrentNoFollow opens CURRENT within r in a single rooted no-follow
// openat syscall, refusing symbolic links (including dangling ones) and
// non-regular files without an Lstat-to-Open TOCTOU window.
func openCurrentNoFollow(r *os.Root) (*os.File, error) {
	dir, err := r.Open(".")
	if err != nil {
		return nil, err
	}
	var fd int
	for {
		fd, err = unix.Openat(int(dir.Fd()), seekparquet.CurrentName, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if !errors.Is(err, syscall.EINTR) {
			break
		}
	}
	runtime.KeepAlive(dir)
	_ = dir.Close()
	if err != nil {
		if errors.Is(err, syscall.ELOOP) || errors.Is(err, syscall.EMLINK) {
			return nil, &fs.PathError{Op: "open", Path: seekparquet.CurrentName, Err: errCurrentNotRegular}
		}
		return nil, &fs.PathError{Op: "open", Path: seekparquet.CurrentName, Err: err}
	}
	f := os.NewFile(uintptr(fd), seekparquet.CurrentName)
	info, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !info.Mode().IsRegular() {
		_ = f.Close()
		return nil, &fs.PathError{Op: "open", Path: seekparquet.CurrentName, Err: errCurrentNotRegular}
	}
	return f, nil
}
