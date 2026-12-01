// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"strings"

	"golang.org/x/sys/windows"
)

type volumeScan struct{}

func (*volumeScan) read(_ context.Context, fd uintptr) *VolumeID {
	const volumeNameGUID = 0x1 // VOLUME_NAME_GUID
	const fileNameOpened = 0x8 // FILE_NAME_OPENED
	const flags = volumeNameGUID | fileNameOpened

	buf := make([]uint16, 512)
	n, err := windows.GetFinalPathNameByHandle(windows.Handle(fd), &buf[0], uint32(len(buf)), flags)
	if err == nil && n >= uint32(len(buf)) {
		buf = make([]uint16, n)
		n, err = windows.GetFinalPathNameByHandle(windows.Handle(fd), &buf[0], uint32(len(buf)), flags)
	}
	if err != nil || n >= uint32(len(buf)) {
		return nil
	}
	return volumeGUID(windows.UTF16ToString(buf[:n]))
}

func volumeGUID(path string) *VolumeID {
	rest, ok := strings.CutPrefix(path, `\\?\Volume{`)
	if !ok {
		return nil
	}
	guid, _, ok := strings.Cut(rest, `}\`)
	if value := canonicalVolumeUUID(guid); ok && value != "" {
		return &VolumeID{Kind: VolumeIDWindowsVolumeGUID, Value: value}
	}
	return nil
}
