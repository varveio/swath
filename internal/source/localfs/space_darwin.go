// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build darwin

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

// statfs(2) counts blocks of f_bsize, the fundamental block
// size (f_iosize is the preferred I/O size).
func statfsSpace(st syscall.Statfs_t) *source.FilesystemSpace {
	return blockSpace(st.Blocks, st.Bfree, st.Bavail, int64(st.Bsize), time.Now())
}
