// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"errors"
	"io/fs"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/reader/listing"
)

// deletePending marks the file at path for deletion through a handle it
// keeps open until the test ends, with the legacy disposition: its
// directory still lists the name, and every open of it fails
// (STATUS_DELETE_PENDING, as ERROR_ACCESS_DENIED), one for
// FILE_READ_ATTRIBUTES alone included, until the handle closes and the
// file goes.
func deletePending(t *testing.T, path string) {
	t.Helper()
	p, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	h, err := windows.CreateFile(p, windows.DELETE, windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE, nil,
		windows.OPEN_EXISTING, windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { windows.CloseHandle(h) })
	deleteFile := uint8(1) // FILE_DISPOSITION_INFO
	if err := windows.SetFileInformationByHandle(h, windows.FileDispositionInfo, &deleteFile, 1); err != nil {
		t.Fatal(err)
	}
	if _, err := readHandle(path, askStandard); !errors.Is(err, fs.ErrPermission) {
		t.Fatalf("a file pending deletion opened for its attributes: %v", err)
	}
}

// TestDeletePending: a file pending deletion, which its directory lists
// and nothing can open, is listed at the stat tier from what the
// enumeration says of it, which needs no open: nothing is unread. At the
// links tier, by path and from a held root, it is left out, counted as a
// stat error and reported unread (listing.ErrAuth), and the listing is
// incomplete, as one with an entry whose stat fails on Unix. Every row
// has the volume's serial number as dev, at either tier, and a held
// root's lookup has it too.
func TestDeletePending(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "a", false)
	mk(t, root, "p", false)
	deletePending(t, filepath.Join(root, "p"))
	var info windows.ByHandleFileInformation
	f := openWindowsTestRoot(t, root)
	if err := windows.GetFileInformationByHandle(windows.Handle(f.Fd()), &info); err != nil {
		t.Fatal(err)
	}
	serial := int64(info.VolumeSerialNumber)

	for _, held := range []bool{false, true} {
		for _, fields := range []Fields{Stat, Links} {
			var o *Opened
			var err error
			if held {
				o, err = OpenDir(f, "", Options{Fields: fields})
			} else {
				o, err = Open(root, Options{Fields: fields}, nil)
			}
			if err != nil {
				t.Fatal(err)
			}
			var mu sync.Mutex
			unread := map[string]error{}
			o.p.unreadTo = func(key string, reason error) {
				mu.Lock()
				defer mu.Unlock()
				unread[key] = reason
			}
			rows, st := walk(t, o.p, 2, 64)
			cov := o.Report().Coverage
			var keys []string
			for _, r := range rows {
				keys = append(keys, r.Key)
				if !r.Data.Has(HasDev) || r.Data.Dev != serial || r.Data.Has(HasNlink) != (fields == Links) {
					t.Errorf("held=%v %s: %s: dev %d nlink %d (present %b), want dev %d", held, fields, r.Key, r.Data.Dev, r.Data.Nlink, r.Data.Present, serial)
				}
			}
			switch fields {
			case Stat:
				if !slices.Equal(keys, []string{"a", "p"}) || st.Errors() != 0 || len(unread) != 0 || !cov.Complete || cov.Unreadable != 0 {
					t.Errorf("held=%v stat: rows %q, errors %d %q, unread %v, coverage %+v; want a and p, complete", held, keys, st.Errors(), st.Samples, unread, cov)
				}
			case Links:
				if !slices.Equal(keys, []string{"a"}) || st.StatErrors != 1 || st.Errors() != 1 || len(unread) != 1 ||
					!errors.Is(unread["p"], listing.ErrAuth) || cov.Complete || cov.Unreadable != 1 {
					t.Errorf("held=%v links: rows %q, stat errors %d, errors %d %q, unread %v, coverage %+v; want a, and p unread (ErrAuth)",
						held, keys, st.StatErrors, st.Errors(), st.Samples, unread, cov)
				}
			}
			if held {
				r, err := o.Lookup(context.Background(), "a")
				if err != nil || r.State != listing.LookupPresent || !r.Row.Data.Has(HasDev) || r.Row.Data.Dev != serial {
					t.Errorf("%s: Lookup(a) = %+v, %v, want dev %d", fields, r, err, serial)
				}
			}
		}
	}
}
