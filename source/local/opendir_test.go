// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin || windows

package local_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"syscall"
	"testing"

	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source/local"
)

func TestOpenDirectoryPaths(t *testing.T) {
	base, err := filepath.EvalSymlinks(t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	nested := filepath.Join(base, "parent", "child")
	if err := os.MkdirAll(nested, 0o755); err != nil {
		t.Fatal(err)
	}
	file := filepath.Join(base, "file")
	if err := os.WriteFile(file, nil, 0o600); err != nil {
		t.Fatal(err)
	}
	canceled, cancel := context.WithCancel(t.Context())
	cancel()

	for _, opener := range []struct {
		name string
		open func(context.Context, string) (*os.File, error)
	}{
		{"read", local.OpenDirectory},
		{"search", local.OpenSearchDirectory},
	} {
		t.Run(opener.name, func(t *testing.T) {
			for _, tc := range []struct {
				name, path string
				want       error
			}{
				{"nested", nested, nil},
				{"file", file, listing.ErrNotDirectory},
				{"file_ancestor", file + string(filepath.Separator) + "child", listing.ErrNotDirectory},
				{"relative", "parent", listing.ErrInvalidRequest},
				{"dotdot", nested + string(filepath.Separator) + "..", listing.ErrInvalidRequest},
				{"missing", filepath.Join(base, "missing"), os.ErrNotExist},
			} {
				t.Run(tc.name, func(t *testing.T) {
					err := checkDirectoryOpen(t, opener.open, t.Context(), tc.path, tc.want)
					if tc.want == listing.ErrNotDirectory && errors.Is(err, listing.ErrLink) {
						t.Fatalf("open file component = %v, unexpectedly matches ErrLink", err)
					}
				})
			}
			t.Run("canceled", func(t *testing.T) {
				checkDirectoryOpen(t, opener.open, canceled, nested, context.Canceled)
			})
			t.Run("links", func(t *testing.T) {
				link := filepath.Join(base, opener.name+"-link")
				if err := os.Symlink(filepath.Dir(nested), link); err != nil {
					if errors.Is(err, os.ErrPermission) || (runtime.GOOS == "windows" && errors.Is(err, syscall.Errno(1314))) {
						t.Skipf("cannot create a symlink: %v", err)
					}
					t.Fatal(err)
				}
				t.Run("middle", func(t *testing.T) {
					err := checkDirectoryOpen(t, opener.open, t.Context(), filepath.Join(link, "child"), listing.ErrNotDirectory)
					if !errors.Is(err, listing.ErrLink) {
						t.Fatalf("open link component = %v, want ErrLink", err)
					}
				})
				t.Run("last", func(t *testing.T) {
					err := checkDirectoryOpen(t, opener.open, t.Context(), link, listing.ErrNotDirectory)
					if !errors.Is(err, listing.ErrLink) {
						t.Fatalf("open link component = %v, want ErrLink", err)
					}
				})
			})
		})
	}
}

func checkDirectoryOpen(t *testing.T, open func(context.Context, string) (*os.File, error), ctx context.Context, path string, want error) error {
	t.Helper()
	f, err := open(ctx, path)
	if f != nil {
		defer f.Close()
	}
	if !errors.Is(err, want) || (f != nil) != (want == nil) {
		t.Fatalf("open %q = (%v, %v), want error %v", path, f, err, want)
	}
	if f != nil {
		info, err := f.Stat()
		if err != nil || !info.IsDir() {
			t.Fatalf("stat opened directory = (%v, %v)", info, err)
		}
	}
	return err
}
