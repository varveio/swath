// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"bufio"
	"context"
	"errors"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strconv"
	"strings"

	"golang.org/x/sys/unix"
)

type volumeScan struct{}

func (s *volumeScan) read(ctx context.Context, fd uintptr) *VolumeID {
	var st unix.Statx_t
	if err := unix.Statx(int(fd), "", unix.AT_EMPTY_PATH|unix.AT_STATX_DONT_SYNC, unix.STATX_MNT_ID, &st); err != nil ||
		st.Mask&unix.STATX_MNT_ID == 0 ||
		st.Attributes_mask&unix.STATX_ATTR_MOUNT_ROOT == 0 || st.Attributes&unix.STATX_ATTR_MOUNT_ROOT == 0 {
		return nil
	}
	mountID := strconv.FormatUint(st.Mnt_id, 10)
	dev := fmt.Sprintf("%d:%d", st.Dev_major, st.Dev_minor)
	return volumeForMount(func() string {
		f, err := os.Open("/proc/self/mountinfo")
		if err != nil {
			return ""
		}
		defer f.Close()
		return wholeVolumeMount(f, mountID, dev)
	}, func() string {
		// /dev/disk/by-uuid is the system's own device UUID table.
		return s.uuidLinks(ctx, "/dev/disk/by-uuid", blockDeviceNumber)[unix.Mkdev(st.Dev_major, st.Dev_minor)]
	})
}

func volumeForMount(mount, uuid func() string) *VolumeID {
	before := mount()
	if before == "" {
		return nil
	}
	if value := uuid(); value != "" && mount() == before {
		return &VolumeID{Kind: VolumeIDFSUUID, Value: value}
	}
	return nil
}

func wholeVolumeMount(r io.Reader, mountID, dev string) string {
	lines := bufio.NewScanner(r)
	for lines.Scan() {
		line := lines.Text()
		left, right, ok := strings.Cut(line, " - ")
		if !ok {
			continue
		}
		fields := strings.Fields(left)
		if len(fields) < 6 || fields[0] != mountID {
			continue
		}
		fsType, _, _ := strings.Cut(right, " ")
		if fields[2] == dev && fields[3] == "/" && (fsType == "ext4" || fsType == "xfs") {
			return line
		}
		return ""
	}
	return ""
}

func (*volumeScan) uuidLinks(ctx context.Context, dir string, device func(string) (uint64, bool, error)) map[uint64]string {
	links, err := os.ReadDir(dir)
	if err != nil {
		return nil
	}
	return indexUUIDLinks(ctx, links, func(name string) (uint64, bool, error) {
		return device(filepath.Join(dir, name))
	})
}

func blockDeviceNumber(path string) (uint64, bool, error) {
	var st unix.Stat_t
	err := unix.Stat(path, &st)
	return uint64(st.Rdev), st.Mode&unix.S_IFMT == unix.S_IFBLK, err //nolint:unconvert // field type differs by architecture
}

func indexUUIDLinks(ctx context.Context, links []os.DirEntry, device func(string) (uint64, bool, error)) map[uint64]string {
	index := make(map[uint64]string)
	for _, link := range links {
		if ctx.Err() != nil {
			return nil
		}
		if link.Type()&os.ModeSymlink == 0 {
			continue
		}
		value := canonicalVolumeUUID(link.Name())
		if value == "" {
			continue
		}
		dev, block, err := device(link.Name())
		if err != nil && !errors.Is(err, os.ErrNotExist) {
			// An unreadable target could be a second link to the same device.
			clear(index)
			return index
		}
		if err == nil && block {
			if _, duplicate := index[dev]; duplicate {
				value = ""
			}
			index[dev] = value
		}
	}
	return index
}
