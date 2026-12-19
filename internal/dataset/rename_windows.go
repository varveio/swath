// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build windows

package dataset

import (
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"
)

// replaceRetry bounds the retries of renameFile; a variable for tests.
var replaceRetry = 2 * time.Second

// renameFile renames old to new, replacing new: MoveFileEx with
// MOVEFILE_REPLACE_EXISTING, as os.Rename, and MOVEFILE_WRITE_THROUGH, so
// the call returns once the move is on disk; the directory sync that
// follows every rename the durability contract relies on flushes the
// entries too. Windows documents no atomicity beyond the replacement, so a
// reader may see no file for an instant. Windows refuses the replacement
// while another handle holds the target open without delete sharing (a
// reader of the report, a concurrent replacement of the same path that has
// not finished): the rename fails with ERROR_ACCESS_DENIED or
// ERROR_SHARING_VIOLATION and nothing has changed. Such a failure is
// retried with backoff until replaceRetry has passed (checked before every
// attempt), then returned with a hint naming the likely cause (a reader of
// the dataset during an --overwrite holds a part, and a directory holding
// an open file cannot be renamed).
func renameFile(old, new string) error { return renameFileUnless(old, new, nil) }

// renameFileUnless is renameFile, unless stop (nil: none) returns an
// error before an attempt, the retries' included: that error, with
// nothing renamed.
func renameFileUnless(old, new string, stop func() error) error {
	from, err := movePath(old)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: old, New: new, Err: err}
	}
	to, err := movePath(new)
	if err != nil {
		return &os.LinkError{Op: "rename", Old: old, New: new, Err: err}
	}
	deadline := time.Now().Add(replaceRetry)
	wait := time.Millisecond
	for {
		if stop != nil {
			if err := stop(); err != nil {
				return err
			}
		}
		err := windows.MoveFileEx(from, to, windows.MOVEFILE_REPLACE_EXISTING|windows.MOVEFILE_WRITE_THROUGH)
		if err == nil {
			return nil
		}
		held := errors.Is(err, windows.ERROR_ACCESS_DENIED) || errors.Is(err, windows.ERROR_SHARING_VIOLATION)
		if !held {
			return &os.LinkError{Op: "rename", Old: old, New: new, Err: err}
		}
		if !time.Now().Add(wait).Before(deadline) {
			return heldFileError(&os.LinkError{Op: "rename", Old: old, New: new, Err: err})
		}
		time.Sleep(wait)
		wait = min(2*wait, 100*time.Millisecond)
	}
}

// renameInRoot renames oldname to newname inside r, replacing newname,
// retrying ERROR_ACCESS_DENIED and ERROR_SHARING_VIOLATION with the same
// bounded backoff as renameFile when another handle holds the target open.
func renameInRoot(r *os.Root, oldname, newname string) error {
	deadline := time.Now().Add(replaceRetry)
	wait := time.Millisecond
	for {
		err := r.Rename(oldname, newname)
		if err == nil {
			return nil
		}
		held := errors.Is(err, windows.ERROR_ACCESS_DENIED) || errors.Is(err, windows.ERROR_SHARING_VIOLATION)
		if !held {
			return err
		}
		if !time.Now().Add(wait).Before(deadline) {
			return heldFileError(err)
		}
		time.Sleep(wait)
		wait = min(2*wait, 100*time.Millisecond)
	}
}

// renameBetweenDirs renames a single entry directly from held directory
// handle src to held directory handle dst using NtCreateFile +
// NtSetInformationFile (FileRenameInformationEx with FileRenameInformation
// fallback), never re-resolving any parent directory path component, and
// retrying sharing violations with the same bounded backoff as renameFile.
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

	deadline := time.Now().Add(replaceRetry)
	wait := time.Millisecond
	for {
		err := renameAtHandles(windows.Handle(sf.Fd()), srcName, windows.Handle(df.Fd()), dstName)
		runtime.KeepAlive(sf)
		runtime.KeepAlive(df)
		if err == nil {
			return nil
		}
		held := errors.Is(err, windows.ERROR_ACCESS_DENIED) || errors.Is(err, windows.ERROR_SHARING_VIOLATION)
		if !held {
			return &os.LinkError{Op: "rename", Old: srcName, New: dstName, Err: err}
		}
		if !time.Now().Add(wait).Before(deadline) {
			return heldFileError(&os.LinkError{Op: "rename", Old: srcName, New: dstName, Err: err})
		}
		time.Sleep(wait)
		wait = min(2*wait, 100*time.Millisecond)
	}
}

type fileRenameInfo struct {
	ReplaceIfExists byte
	RootDirectory   windows.Handle
	FileNameLength  uint32
	FileName        [windows.MAX_PATH]uint16
}

type fileRenameInfoEx struct {
	Flags          uint32
	RootDirectory  windows.Handle
	FileNameLength uint32
	FileName       [windows.MAX_PATH]uint16
}

func renameAtHandles(srcDir windows.Handle, srcName string, dstDir windows.Handle, dstName string) error {
	objName, err := windows.NewNTUnicodeString(srcName)
	if err != nil {
		return err
	}
	oa := &windows.OBJECT_ATTRIBUTES{
		RootDirectory: srcDir,
		ObjectName:    objName,
		Attributes:    windows.OBJ_CASE_INSENSITIVE,
	}
	oa.Length = uint32(unsafe.Sizeof(*oa))

	var h windows.Handle
	err = windows.NtCreateFile(
		&h,
		windows.DELETE|windows.SYNCHRONIZE,
		oa,
		&windows.IO_STATUS_BLOCK{},
		nil,
		0,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		windows.FILE_OPEN,
		windows.FILE_OPEN_REPARSE_POINT|windows.FILE_OPEN_FOR_BACKUP_INTENT|windows.FILE_SYNCHRONOUS_IO_NONALERT,
		0,
		0,
	)
	runtime.KeepAlive(objName)
	if err != nil {
		if st, ok := err.(windows.NTStatus); ok {
			return st.Errno()
		}
		return err
	}
	defer windows.CloseHandle(h)

	p16, err := windows.UTF16FromString(dstName)
	if err != nil {
		return err
	}
	var infoEx fileRenameInfoEx
	if len(p16) > len(infoEx.FileName) {
		return windows.ERROR_INVALID_NAME
	}
	const (
		fileRenameReplaceIfExists = 0x00000001
		fileRenamePOSIXSemantics  = 0x00000002
		fileRenameInformation     = 10
		fileRenameInformationEx   = 65
	)
	infoEx.Flags = fileRenameReplaceIfExists | fileRenamePOSIXSemantics
	infoEx.RootDirectory = dstDir
	copy(infoEx.FileName[:], p16)
	infoEx.FileNameLength = uint32((len(p16) - 1) * 2)

	err = windows.NtSetInformationFile(
		h,
		&windows.IO_STATUS_BLOCK{},
		(*byte)(unsafe.Pointer(&infoEx)),
		uint32(unsafe.Sizeof(infoEx)),
		fileRenameInformationEx,
	)
	if err == nil {
		return nil
	}

	var info fileRenameInfo
	info.ReplaceIfExists = 1
	info.RootDirectory = dstDir
	copy(info.FileName[:], p16)
	info.FileNameLength = infoEx.FileNameLength

	err = windows.NtSetInformationFile(
		h,
		&windows.IO_STATUS_BLOCK{},
		(*byte)(unsafe.Pointer(&info)),
		uint32(unsafe.Sizeof(info)),
		fileRenameInformation,
	)
	if st, ok := err.(windows.NTStatus); ok {
		return st.Errno()
	}
	return err
}

// movePath is p as MoveFileExW takes it: as given while its absolute
// form fits in MAX_PATH, else absolute under the \\?\ prefix, as package
// os does for its own calls.
func movePath(p string) (*uint16, error) {
	if a, err := filepath.Abs(p); err == nil && len(a) >= windows.MAX_PATH-12 && !strings.HasPrefix(a, `\\?\`) {
		if strings.HasPrefix(a, `\\`) {
			p = `\\?\UNC\` + a[2:]
		} else {
			p = `\\?\` + a
		}
	}
	return windows.UTF16PtrFromString(p)
}
