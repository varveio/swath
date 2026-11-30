// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/reader/listing"
)

func TestWindowsHeldRootLinksIdentity(t *testing.T) {
	path := t.TempDir()
	mk(t, path, "a/first", false)
	mk(t, path, "b", true)
	if err := os.Link(filepath.Join(path, "a", "first"), filepath.Join(path, "b", "second")); err != nil {
		t.Fatal(err)
	}
	first := openWindowsTestRoot(t, filepath.Join(path, "a", "first"))
	var fileInfo windows.ByHandleFileInformation
	infoErr := windows.GetFileInformationByHandle(windows.Handle(first.Fd()), &fileInfo)
	closeErr := first.Close()
	if err := errors.Join(infoErr, closeErr); err != nil {
		t.Fatal(err)
	}
	wantIndex := handleFileIndex(fileInfo)
	if wantIndex == 0 {
		t.Fatal("a/first has a zero file index")
	}

	moved := path + ".moved"
	t.Cleanup(func() { os.RemoveAll(moved) })
	root := openWindowsTestRoot(t, path)
	var info windows.ByHandleFileInformation
	if err := windows.GetFileInformationByHandle(windows.Handle(root.Fd()), &info); err != nil {
		t.Fatal(err)
	}
	o, err := OpenDir(root, "", Options{Fields: Links})
	if err != nil {
		t.Fatalf("OpenDir links: %v", err)
	}

	// Replace the root's original path before any listing or lookup.
	if err := os.Rename(path, moved); err != nil {
		t.Fatal(err)
	}
	mk(t, path, "a/first", false)
	mk(t, path, "b/second", false)

	rows, st := walk(t, o.p, 2, 64)
	if len(rows) != 4 || st.Errors() != 0 || st.Handles.Files != 2 || st.Handles.Dirs != 2 || len(st.Handles.Failed) != 0 {
		t.Fatalf("held links listing: %d rows, %d errors, handles %+v", len(rows), st.Errors(), st.Handles)
	}
	files := make(map[string]Entry)
	for _, row := range rows {
		if row.Data.Kind == KindFile {
			files[row.Key] = row.Data
		}
	}
	wantDev := int64(info.VolumeSerialNumber)
	for _, key := range []string{"a/first", "b/second"} {
		e := files[key]
		if !e.Has(HasDev|HasInode|HasNlink) || e.Dev != wantDev || e.Inode != wantIndex || e.Nlink != 2 {
			t.Errorf("%s: %+v, want volume %d, index %d and 2 links", key, e, wantDev, wantIndex)
		}
		r, err := o.Lookup(context.Background(), key)
		if err != nil || r.State != listing.LookupPresent || !r.Row.Data.Has(HasDev|HasInode|HasNlink) ||
			r.Row.Data.Dev != wantDev || r.Row.Data.Inode != wantIndex || r.Row.Data.Nlink != 2 {
			t.Errorf("Lookup(%q) = %+v, %v, want volume %d, index %d and 2 links", key, r, err, wantDev, wantIndex)
		}
	}
}

func TestWindowsHeldRootLinksReparseLeaves(t *testing.T) {
	path, outside := t.TempDir(), t.TempDir()
	mk(t, outside, "secret", false)
	root := openWindowsTestRoot(t, path)
	o, err := OpenDir(root, "", Options{Fields: Links, LinkTarget: true})
	if err != nil {
		t.Fatalf("OpenDir links: %v", err)
	}
	link := filepath.Join(path, "symlink")
	if err := os.Symlink(outside, link); err != nil {
		if errors.Is(err, windows.ERROR_PRIVILEGE_NOT_HELD) {
			t.Skipf("creating symlinks requires privilege on this host: %v", err)
		}
		t.Fatal(err)
	}
	junction(t, filepath.Join(path, "junction"), outside)

	rows, st := walk(t, o.p, 2, 64)
	if len(rows) != 2 || st.Errors() != 0 || st.DirOpens.Opened != 1 || st.Handles.Files != 2 || len(st.Handles.Failed) != 0 {
		t.Fatalf("reparse leaves: %d rows, %d errors, %d directory opens, handles %+v",
			len(rows), st.Errors(), st.DirOpens.Opened, st.Handles)
	}
	for i, key := range []string{"junction", "symlink"} {
		leaf := openWindowsTestRoot(t, filepath.Join(path, key))
		var info windows.ByHandleFileInformation
		if err := windows.GetFileInformationByHandle(windows.Handle(leaf.Fd()), &info); err != nil {
			t.Fatal(err)
		}
		e := rows[i].Data
		if rows[i].Key != key || e.Kind != KindSymlink || !e.Has(HasLink|HasDev|HasInode|HasNlink) ||
			e.LinkTarget != filepath.ToSlash(outside) || e.Dev != int64(info.VolumeSerialNumber) ||
			e.Inode != int64(info.FileIndexHigh)<<32|int64(info.FileIndexLow) || e.Nlink != info.NumberOfLinks {
			t.Errorf("%s: row %+v, want the reparse point's own identity and target", key, rows[i])
		}
		r, err := o.Lookup(context.Background(), key+"/secret")
		if err != nil || r.State != listing.LookupUnknown || !errors.Is(r.Err, listing.ErrNotDirectory) {
			t.Errorf("Lookup through %s = %+v, %v", key, r, err)
		}
	}
}
