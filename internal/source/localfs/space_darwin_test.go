// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"os"
	"path/filepath"
	"syscall"
	"testing"
)

func TestHeldRootSpace(t *testing.T) {
	dir := filepath.Join(t.TempDir(), "root")
	mk(t, dir, "file", false)
	var st syscall.Statfs_t
	if err := syscall.Statfs(dir, &st); err != nil {
		t.Fatal(err)
	}
	want := int64(st.Blocks) * int64(st.Bsize)

	o, err := OpenHeld(holdDir(t, dir), "label://root", "", Options{Fields: Stat}, nil)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(dir, dir+".moved"); err != nil {
		t.Fatal(err)
	}
	walk(t, o.p, 1, 1<<20)
	if space := o.Report().Filesystem; space == nil || space.TotalBytes <= 0 || space.TotalBytes != want {
		t.Fatalf("held root filesystem space = %+v, want total %d bytes", space, want)
	}
}
