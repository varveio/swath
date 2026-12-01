// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"fmt"
	"syscall"
	"unsafe"

	"golang.org/x/sys/unix"
)

type volumeScan struct{}

func (*volumeScan) read(_ context.Context, fd uintptr) *VolumeID {
	var fs unix.Statfs_t
	if err := unix.Fstatfs(int(fd), &fs); err != nil ||
		fs.Flags&(unix.MNT_LOCAL|unix.MNT_SNAPSHOT) != unix.MNT_LOCAL ||
		unix.ByteSliceToString(fs.Fstypename[:]) != "apfs" {
		return nil
	}
	attr := unix.Attrlist{
		Bitmapcount: unix.ATTR_BIT_MAP_COUNT,
		Commonattr:  unix.ATTR_CMN_RETURNED_ATTRS,
		Volattr:     unix.ATTR_VOL_INFO | unix.ATTR_VOL_UUID,
	}
	// The buffer starts with its length and the five returned-attribute masks.
	var result struct {
		length uint32
		masks  [5]uint32
		uuid   [16]byte
	}
	_, _, errno := syscall.Syscall6(unix.SYS_FGETATTRLIST, fd, uintptr(unsafe.Pointer(&attr)),
		uintptr(unsafe.Pointer(&result)), unsafe.Sizeof(result), 0, 0)
	if errno != 0 || result.length != uint32(unsafe.Sizeof(result)) ||
		result.masks[1]&unix.ATTR_VOL_UUID == 0 || result.uuid == [16]byte{} {
		return nil
	}
	u := result.uuid
	return &VolumeID{Kind: VolumeIDAPFSVolumeUUID, Value: fmt.Sprintf("%x-%x-%x-%x-%x", u[:4], u[4:6], u[6:8], u[8:10], u[10:])}
}
