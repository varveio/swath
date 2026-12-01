// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package localfs

import (
	"runtime"
	"syscall"
	"time"

	"github.com/varveio/swath/internal/source"
)

func (p *Provider) heldRootSpace() *source.FilesystemSpace {
	root := p.heldFile
	var st syscall.Statfs_t
	err := syscall.Fstatfs(int(root.Fd()), &st)
	runtime.KeepAlive(root)
	if err != nil {
		return nil
	}
	return statfsSpace(st)
}

func measureSpace(root string, _ bool) *source.FilesystemSpace {
	var st syscall.Statfs_t
	if err := syscall.Statfs(root, &st); err != nil {
		return nil
	}
	return statfsSpace(st)
}

// statfs(2) counts blocks in fragment units (f_frsize);
// f_bsize is the preferred I/O size, which differs on NFS. A kernel that
// leaves f_frsize 0 counts in f_bsize.
func statfsSpace(st syscall.Statfs_t) *source.FilesystemSpace {
	unit := int64(st.Frsize) //nolint:unconvert // field types differ by architecture
	if unit == 0 {
		unit = int64(st.Bsize) //nolint:unconvert // field types differ by architecture
	}
	return blockSpace(st.Blocks, st.Bfree, st.Bavail, unit, time.Now())
}
