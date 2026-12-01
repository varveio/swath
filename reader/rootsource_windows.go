// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build windows

package reader

import (
	"errors"
	"io/fs"
	"os"
	"runtime"
	"unsafe"

	seekparquet "github.com/varveio/seekparquet/go"
	"golang.org/x/sys/windows"
)

// openFlags open a file read-only; opening does not block on a special
// file here.
const openFlags = os.O_RDONLY

// openCurrentNoFollow opens CURRENT within r in a single rooted no-follow
// NtCreateFile syscall, refusing reparse points (including symbolic links)
// and directories without an Lstat-to-Open TOCTOU window.
func openCurrentNoFollow(r *os.Root) (*os.File, error) {
	dir, err := r.Open(".")
	if err != nil {
		return nil, err
	}
	objName, err := windows.NewNTUnicodeString(seekparquet.CurrentName)
	if err != nil {
		_ = dir.Close()
		return nil, &fs.PathError{Op: "open", Path: seekparquet.CurrentName, Err: err}
	}
	oa := &windows.OBJECT_ATTRIBUTES{
		RootDirectory: windows.Handle(dir.Fd()),
		ObjectName:    objName,
		Attributes:    windows.OBJ_CASE_INSENSITIVE,
	}
	oa.Length = uint32(unsafe.Sizeof(*oa))

	var h windows.Handle
	var iosb windows.IO_STATUS_BLOCK
	err = windows.NtCreateFile(
		&h,
		windows.FILE_READ_DATA|windows.FILE_READ_ATTRIBUTES|windows.SYNCHRONIZE,
		oa,
		&iosb,
		nil,
		0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		windows.FILE_OPEN,
		windows.FILE_OPEN_REPARSE_POINT|windows.FILE_SYNCHRONOUS_IO_NONALERT|windows.FILE_NON_DIRECTORY_FILE,
		0,
		0,
	)
	runtime.KeepAlive(dir)
	runtime.KeepAlive(objName)
	_ = dir.Close()
	if err != nil {
		var st windows.NTStatus
		if errors.As(err, &st) {
			switch st {
			case windows.STATUS_OBJECT_NAME_NOT_FOUND:
				return nil, &fs.PathError{Op: "open", Path: seekparquet.CurrentName, Err: fs.ErrNotExist}
			case windows.STATUS_FILE_IS_A_DIRECTORY:
				return nil, &fs.PathError{Op: "open", Path: seekparquet.CurrentName, Err: errCurrentNotRegular}
			default:
				return nil, &fs.PathError{Op: "open", Path: seekparquet.CurrentName, Err: st.Errno()}
			}
		}
		return nil, &fs.PathError{Op: "open", Path: seekparquet.CurrentName, Err: err}
	}

	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(h, &info); err != nil {
		_ = windows.CloseHandle(h)
		return nil, &fs.PathError{Op: "open", Path: seekparquet.CurrentName, Err: err}
	}
	if info.FileAttributes&windows.FILE_ATTRIBUTE_REPARSE_POINT != 0 || info.FileAttributes&windows.FILE_ATTRIBUTE_DIRECTORY != 0 {
		_ = windows.CloseHandle(h)
		return nil, &fs.PathError{Op: "open", Path: seekparquet.CurrentName, Err: errCurrentNotRegular}
	}

	f := os.NewFile(uintptr(h), seekparquet.CurrentName)
	fi, err := f.Stat()
	if err != nil {
		_ = f.Close()
		return nil, err
	}
	if !fi.Mode().IsRegular() {
		_ = f.Close()
		return nil, &fs.PathError{Op: "open", Path: seekparquet.CurrentName, Err: errCurrentNotRegular}
	}
	return f, nil
}
