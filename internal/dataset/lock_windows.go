// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build windows

package dataset

import (
	"errors"
	"io/fs"
	"os"
	"runtime"
	"unsafe"

	"golang.org/x/sys/windows"
)

// lockFile takes an exclusive non-blocking lock on the lock file's first
// byte, matching internal/journal's output lock so snapshot commits and
// swath list --overwrite mutually exclude each other.
func lockFile(f *os.File) error {
	return windows.LockFileEx(windows.Handle(f.Fd()), windows.LOCKFILE_EXCLUSIVE_LOCK|windows.LOCKFILE_FAIL_IMMEDIATELY, 0, 1, 0, new(windows.Overlapped))
}

// isLockContended reports whether err from lockFile indicates another
// handle currently holds the lock.
func isLockContended(err error) bool {
	return errors.Is(err, windows.ERROR_LOCK_VIOLATION)
}

// unlockFile releases the lock explicitly before the handle closes so the
// next waiter acquires it at once.
func unlockFile(f *os.File) {
	_ = windows.UnlockFileEx(windows.Handle(f.Fd()), 0, 1, 0, new(windows.Overlapped))
}

// openCurrentNoFollow opens CurrentName inside r in a single NtCreateFile
// call relative to r's directory handle without following reparse points
// (symlinks or junctions), and verifies by handle attributes and Stat that
// the opened handle is a regular file.
func openCurrentNoFollow(r *os.Root) (*os.File, error) {
	dir, err := r.Open(".")
	if err != nil {
		return nil, err
	}
	defer dir.Close()

	name, err := windows.NewNTUnicodeString(CurrentName)
	if err != nil {
		return nil, err
	}
	oa := &windows.OBJECT_ATTRIBUTES{
		RootDirectory: windows.Handle(dir.Fd()),
		ObjectName:    name,
		Attributes:    windows.OBJ_CASE_INSENSITIVE,
	}
	oa.Length = uint32(unsafe.Sizeof(*oa))

	var h windows.Handle
	err = windows.NtCreateFile(
		&h,
		windows.FILE_GENERIC_READ,
		oa,
		&windows.IO_STATUS_BLOCK{},
		nil,
		0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		windows.FILE_OPEN,
		windows.FILE_OPEN_REPARSE_POINT|windows.FILE_SYNCHRONOUS_IO_NONALERT|windows.FILE_NON_DIRECTORY_FILE,
		0,
		0,
	)
	runtime.KeepAlive(dir)
	runtime.KeepAlive(name)
	if err != nil {
		var st windows.NTStatus
		if errors.As(err, &st) {
			switch st {
			case windows.STATUS_OBJECT_NAME_NOT_FOUND:
				return nil, &fs.PathError{Op: "open", Path: CurrentName, Err: fs.ErrNotExist}
			case windows.STATUS_FILE_IS_A_DIRECTORY:
				return nil, &LayoutError{Path: CurrentName, Want: "a regular file", Got: "a directory"}
			default:
				return nil, &fs.PathError{Op: "open", Path: CurrentName, Err: st.Errno()}
			}
		}
		return nil, &fs.PathError{Op: "open", Path: CurrentName, Err: err}
	}

	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		_ = windows.CloseHandle(h)
		return nil, &fs.PathError{Op: "stat", Path: CurrentName, Err: err}
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 {
		_ = windows.CloseHandle(h)
		return nil, &LayoutError{Path: CurrentName, Want: "a regular file", Got: "a symbolic link"}
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
		_ = windows.CloseHandle(h)
		return nil, &LayoutError{Path: CurrentName, Want: "a regular file", Got: "a directory"}
	}

	f := os.NewFile(uintptr(h), CurrentName)
	got, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !got.Mode().IsRegular() {
		_ = f.Close()
		return nil, &LayoutError{Path: CurrentName, Want: "a regular file", Got: kind(got.Mode())}
	}
	return f, nil
}
