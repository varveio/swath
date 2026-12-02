// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package dataset

import (
	"errors"
	"io/fs"
	"os"
	"syscall"

	"golang.org/x/sys/unix"
)

// lockFile takes an exclusive non-blocking advisory lock on f, matching
// internal/journal's output lock so snapshot commits and swath list
// --overwrite mutually exclude each other.
func lockFile(f *os.File) error {
	for {
		err := syscall.Flock(int(f.Fd()), syscall.LOCK_EX|syscall.LOCK_NB)
		if !errors.Is(err, syscall.EINTR) {
			return err
		}
	}
}

// isLockContended reports whether err from lockFile indicates another
// holder currently holds the lock.
func isLockContended(err error) bool {
	return errors.Is(err, syscall.EWOULDBLOCK) || errors.Is(err, syscall.EAGAIN)
}

// unlockFile: closing the descriptor releases the flock at once.
func unlockFile(*os.File) {}

// openCurrentNoFollow opens CurrentName inside r in a single openat syscall
// with O_NOFOLLOW|O_NONBLOCK so symlinks and FIFOs are refused without
// following or blocking, and a concurrent atomic rename of CURRENT never
// triggers a spurious ErrUnsafeLayout.
func openCurrentNoFollow(r *os.Root) (*os.File, error) {
	dir, err := r.Open(".")
	if err != nil {
		return nil, err
	}
	defer dir.Close()

	var fd int
	for {
		fd, err = unix.Openat(int(dir.Fd()), CurrentName, unix.O_RDONLY|unix.O_NONBLOCK|unix.O_NOFOLLOW|unix.O_CLOEXEC, 0)
		if !errors.Is(err, unix.EINTR) {
			break
		}
	}
	if err != nil {
		if errors.Is(err, unix.ELOOP) || errors.Is(err, unix.EMLINK) {
			return nil, &LayoutError{Path: CurrentName, Want: "a regular file", Got: "a symbolic link"}
		}
		return nil, &fs.PathError{Op: "openat", Path: CurrentName, Err: err}
	}
	f := os.NewFile(uintptr(fd), CurrentName)
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		_ = f.Close()
		return nil, &LayoutError{Path: CurrentName, Want: "a regular file", Got: kind(fi.Mode())}
	}
	return f, nil
}
