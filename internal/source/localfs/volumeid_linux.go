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
	"sync"

	"golang.org/x/sys/unix"
)

type volumeScan struct {
	mu    sync.Mutex
	links map[uint64]string
}

func (s *volumeScan) read(ctx context.Context, fd uintptr) *VolumeID {
	var st unix.Statx_t
	if err := unix.Statx(int(fd), "", unix.AT_EMPTY_PATH|unix.AT_STATX_DONT_SYNC, unix.STATX_MNT_ID, &st); err != nil ||
		st.Mask&unix.STATX_MNT_ID == 0 {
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
		return s.uuidLinks(ctx)[unix.Mkdev(st.Dev_major, st.Dev_minor)]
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

func (s *volumeScan) uuidLinks(ctx context.Context) map[uint64]string {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.links != nil {
		return s.links
	}
	const dir = "/dev/disk/by-uuid"
	links, err := os.ReadDir(dir)
	if err != nil {
		links = nil
	}
	index := indexUUIDLinks(ctx, links, func(name string) (uint64, bool, error) {
		var st unix.Stat_t
		err := unix.Stat(filepath.Join(dir, name), &st)
		return uint64(st.Rdev), st.Mode&unix.S_IFMT == unix.S_IFBLK, err //nolint:unconvert // field type differs by architecture
	})
	if ctx.Err() == nil {
		s.links = index
	}
	return index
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
