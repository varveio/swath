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
	unit := int64(st.Frsize) //nolint:unconvert // field types differ by architecture
	if unit == 0 {
		unit = int64(st.Bsize) //nolint:unconvert // field types differ by architecture
	}
	want := int64(st.Blocks) * unit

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
