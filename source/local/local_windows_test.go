// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package local_test

import (
	"errors"
	"os"
	"os/exec"
	"path/filepath"
	"testing"
	"time"
	"unsafe"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
	"github.com/varveio/swath/source/local"
)

func openAttributes(t *testing.T, path string, access uint32) windows.Handle {
	t.Helper()
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	h, err := windows.CreateFile(name, windows.FILE_READ_ATTRIBUTES|access,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil,
		windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		t.Fatal(err)
	}
	return h
}

func hold(t *testing.T, dir string) *os.File {
	t.Helper()
	root := os.NewFile(uintptr(openAttributes(t, dir, windows.FILE_LIST_DIRECTORY)), dir)
	t.Cleanup(func() { root.Close() })
	return root
}

func open(t *testing.T, root *os.File) *source.Source {
	t.Helper()
	src, err := local.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() })
	return src
}

func TestOpenDirectoryJunction(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	junction := filepath.Join(base, "junction")
	if out, err := exec.Command("cmd", "/c", "mklink", "/J", junction, t.TempDir()).CombinedOutput(); err != nil {
		t.Fatalf("mklink /J: %v: %s", err, out)
	}
	err = checkDirectoryOpen(t, local.OpenDirectory, t.Context(), junction, listing.ErrNotDirectory)
	if !errors.Is(err, listing.ErrLink) {
		t.Fatalf("open junction = %v, want ErrLink", err)
	}
}

func TestWindowsLiveHandleFacts(t *testing.T) {
	ctx := t.Context()
	path := t.TempDir()
	dir := filepath.Join(path, "data")
	if err := os.Mkdir(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	first := filepath.Join(dir, "first")
	if err := os.WriteFile(first, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(first, filepath.Join(dir, "second")); err != nil {
		t.Fatal(err)
	}
	// Update through only one name. NTFS can leave the other name's
	// enumeration metadata stale until that name is opened.
	if err := os.WriteFile(first, []byte("small file"), 0o644); err != nil {
		t.Fatal(err)
	}
	junction := filepath.Join(dir, "junction")
	target := t.TempDir()
	if err := os.WriteFile(filepath.Join(target, "outside"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if out, err := exec.Command("cmd", "/c", "mklink", "/J", junction, target).CombinedOutput(); err != nil {
		t.Fatalf("mklink /J: %v: %s", err, out)
	}

	root := os.NewFile(uintptr(openAttributes(t, path, windows.FILE_LIST_DIRECTORY)), path)
	defer root.Close()
	src, err := local.Open(root)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	check := func(where string, e *listing.Entry, key string, kind listing.Kind, groundPath string, links uint32) {
		t.Helper()
		if e == nil || string(e.Key) != key || e.Kind != kind {
			t.Fatalf("%s: got %+v, want %s of kind %v", where, e, key, kind)
		}
		if links != 0 && (e.Links == nil || *e.Links != links) {
			t.Errorf("%s %s: missing or incorrect link count, want %d", where, key, links)
		}
		h := openAttributes(t, groundPath, 0)
		defer windows.CloseHandle(h)
		var info windows.ByHandleFileInformation
		if err := windows.GetFileInformationByHandle(h, &info); err != nil {
			t.Fatal(err)
		}
		id := uint64(info.FileIndexHigh)<<32 | uint64(info.FileIndexLow)
		if id == 0 || e.Inode == nil || *e.Inode != id || e.Device == nil || *e.Device != uint64(info.VolumeSerialNumber) {
			t.Errorf("%s %s: missing or incorrect volume serial or file ID", where, key)
		}
		var standard struct {
			allocation, size         int64
			links                    uint32
			deletePending, directory uint8
		}
		if err := windows.GetFileInformationByHandleEx(h, windows.FileStandardInfo,
			(*byte)(unsafe.Pointer(&standard)), uint32(unsafe.Sizeof(standard))); err != nil {
			t.Fatal(err)
		}
		if e.Links == nil || *e.Links != standard.links {
			t.Errorf("%s %s: link count does not match FileStandardInfo", where, key)
		}
		if e.AllocatedBytes == nil || *e.AllocatedBytes != standard.allocation {
			t.Errorf("%s %s: missing or incorrect allocated bytes, want %d", where, key, standard.allocation)
		}
		if e.Size == nil || *e.Size != standard.size {
			t.Errorf("%s %s: missing or incorrect size, want %d", where, key, standard.size)
		}
		const ticksPerSecond = 10_000_000
		filetimeEpoch := time.Date(1601, time.January, 1, 0, 0, 0, 0, time.UTC)
		ticks := uint64(info.LastWriteTime.HighDateTime)<<32 | uint64(info.LastWriteTime.LowDateTime)
		wantTime := time.Unix(filetimeEpoch.Unix()+int64(ticks/ticksPerSecond), int64(ticks%ticksPerSecond)*100).UTC()
		if e.LastModified == nil || !e.LastModified.Equal(wantTime) {
			t.Errorf("%s %s: missing or incorrect last-write time, want %s", where, key, wantTime)
		}
	}

	checkChild := func(where string, e *listing.Entry) {
		t.Helper()
		switch string(e.Key) {
		case "data/first", "data/second":
			check(where, e, string(e.Key), listing.KindFile, first, 2)
		case "data/junction":
			check(where, e, "data/junction", listing.KindSymlink, junction, 0)
		default:
			t.Errorf("%s: unexpected child %q", where, e.Key)
		}
	}
	for _, key := range []string{"data/first", "data/second", "data/junction"} {
		r, err := src.Lookup(ctx, []byte(key))
		if err != nil || r.State != listing.LookupPresent || r.Entry == nil || string(r.Entry.Key) != key {
			t.Fatalf("Lookup(%q) = %+v, %v", key, r, err)
		}
		checkChild("Lookup", r.Entry)
	}

	page, err := src.Page(ctx, listing.PageRequest{Prefix: []byte("data/"), Limit: 10})
	if err != nil || len(page.Entries) != 3 {
		t.Fatalf("Page = %+v, %v", page, err)
	}
	check("Page Self", page.Self, "data/", listing.KindDir, dir, 0)
	for i := range page.Entries {
		checkChild("Page", &page.Entries[i])
	}

	summary, err := src.Walk(ctx, listing.WalkRequest{Prefix: []byte("data/"), Workers: 1}, func(b listing.WalkBatch) error {
		for i := range b.Entries {
			e := &b.Entries[i]
			if string(e.Key) == "data/" {
				check("Walk scope", e, "data/", listing.KindDir, dir, 0)
			} else {
				checkChild("Walk", e)
			}
		}
		return nil
	})
	if err != nil || !summary.Complete || summary.Entries != 4 {
		t.Fatalf("Walk = %+v, %v", summary, err)
	}
}
