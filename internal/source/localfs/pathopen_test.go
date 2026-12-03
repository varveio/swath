// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/varveio/swath/reader/listing"
)

// Exercise the Windows CLI's path-based decision on every platform. The
// injected missing-path error can mean either a child or the whole drive.
func TestPathOpenMissing(t *testing.T) {
	for _, state := range []string{"child-gone", "root-gone", "root-replaced", "root-uncheckable", "root-range", "selected-prefix", "permission"} {
		t.Run(state, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "root")
			if err := os.Mkdir(root, 0700); err != nil {
				t.Fatal(err)
			}
			o, err := Open(root, Options{Fields: Stat}, nil)
			if err != nil {
				t.Fatal(err)
			}
			p := o.p
			r := Range{path: filepath.Join(root, "gone"), prefix: "gone/"}
			if state == "root-range" {
				r = p.Root()
			}
			if state == "selected-prefix" {
				p.prefix = r.prefix
			}
			if state == "root-gone" || state == "root-replaced" || state == "root-uncheckable" {
				// Preserve the original inode so a replacement cannot reuse it.
				if err := os.Rename(root, root+"-old"); err != nil {
					t.Fatal(err)
				}
			}
			if state == "root-replaced" {
				if err := os.Mkdir(root, 0700); err != nil {
					t.Fatal(err)
				}
			}
			if state == "root-uncheckable" {
				if err := os.WriteFile(root, nil, 0600); err != nil {
					t.Fatal(err)
				}
			}
			injected := missingPathError()
			if state == "permission" {
				injected = os.ErrPermission
			}
			saved := openPath
			t.Cleanup(func() { openPath = saved })
			calls := 0
			openPath = func(path string) (*os.File, error) {
				calls++
				if path != r.path {
					t.Fatalf("open %q, want %q", path, r.path)
				}
				return nil, &os.PathError{Op: "open", Path: path, Err: injected}
			}
			unread, unreadable := 0, 0
			p.unreadTo = func(key string, reason error) {
				unread++
				wantReason := listing.ErrUnavailable
				if state == "permission" {
					wantReason = listing.ErrAuth
				}
				if key != r.prefix || !errors.Is(reason, wantReason) || !errors.Is(reason, injected) {
					t.Errorf("unread %q: %v", key, reason)
				}
			}
			p.unreadable = func(string) { unreadable++ }
			var st Stats
			f, ok := p.openChecked(r, &st)
			if f != nil || ok || calls != 1 {
				t.Fatalf("open: %v, %v; calls=%d", f, ok, calls)
			}
			wantGone, wantErrors := int64(0), int64(1)
			if state == "child-gone" {
				wantGone, wantErrors = 1, 0
			}
			wantCallback := wantErrors
			if state == "root-range" {
				wantCallback = 0
			}
			if st.Vanished != wantGone || st.VanishedDirs != wantGone || st.OpenErrors != wantErrors ||
				int64(unread) != wantErrors || int64(unreadable) != wantCallback {
				t.Fatalf("vanished=%d dirs=%d open_errors=%d unread=%d callback=%d; want vanished=%d errors=%d",
					st.Vanished, st.VanishedDirs, st.OpenErrors, unread, unreadable, wantGone, wantErrors)
			}
		})
	}
}
