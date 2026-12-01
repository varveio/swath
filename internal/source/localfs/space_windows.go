// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build windows

package localfs

import (
	"path/filepath"
	"runtime"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/internal/source"
)

var ntQueryVolumeInformationFile = windows.NewLazySystemDLL("ntdll.dll").NewProc("NtQueryVolumeInformationFile")

const fileFsFullSizeInformation = 7

var queryVolumeSize = func(h windows.Handle, size *fsFullSizeInformation) windows.NTStatus {
	var status windows.IO_STATUS_BLOCK
	result, _, _ := ntQueryVolumeInformationFile.Call(uintptr(h), uintptr(unsafe.Pointer(&status)),
		uintptr(unsafe.Pointer(size)), unsafe.Sizeof(*size), fileFsFullSizeInformation)
	return windows.NTStatus(result)
}

// fsFullSizeInformation mirrors FILE_FS_FULL_SIZE_INFORMATION.
type fsFullSizeInformation struct {
	totalUnits     uint64
	availableUnits uint64
	freeUnits      uint64
	sectorsPerUnit uint32
	bytesPerSector uint32
}

func (p *Provider) heldRootSpace() *source.FilesystemSpace {
	root := p.heldFile
	space := measureVolumeSpace(windows.Handle(root.Fd()))
	runtime.KeepAlive(root)
	return space
}

// A file root measures its directory. The open follows links and junctions.
func measureSpace(root string, file bool) *source.FilesystemSpace {
	if file {
		root = filepath.Dir(root)
	}
	path, err := windows.UTF16PtrFromString(longPathW(root))
	if err != nil {
		return nil
	}
	h, err := windows.CreateFile(path, windows.FILE_READ_ATTRIBUTES, heldShare,
		nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS, 0)
	if err != nil {
		return nil
	}
	defer windows.CloseHandle(h)
	return measureVolumeSpace(h)
}

// The full size query gives total and available units within the caller's
// quota, and free units for the whole volume.
func measureVolumeSpace(h windows.Handle) *source.FilesystemSpace {
	var size fsFullSizeInformation
	if queryVolumeSize(h, &size) != windows.STATUS_SUCCESS {
		return nil
	}
	unit := int64(uint64(size.sectorsPerUnit) * uint64(size.bytesPerSector))
	return blockSpace(size.totalUnits, size.freeUnits, size.availableUnits, unit, time.Now())
}
