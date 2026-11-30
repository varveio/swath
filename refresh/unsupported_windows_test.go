// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh_test

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"sync/atomic"
	"testing"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/refresh"
	"github.com/varveio/swath/source"
	"github.com/varveio/swath/source/local"
	"github.com/varveio/swath/source/s3"
)

// TestUnsupportedOnWindows: on Windows a local source opens, but neither
// it nor a bucket takes a refresh: Prepare is listing.ErrUnsupported for
// both, before any request to the bucket, and so is Prune.
func TestUnsupportedOnWindows(t *testing.T) {
	ctx := context.Background()
	ds := t.TempDir()

	dir, err := local.Open(openWindowsRoot(t, t.TempDir()))
	if err != nil {
		t.Fatalf("local.Open: %v", err)
	}
	defer dir.Close()

	var requests atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		http.Error(w, "no request expected", http.StatusInternalServerError)
	}))
	defer srv.Close()
	bucket, err := s3.Open(ctx, "b", s3.Options{Endpoint: srv.URL, PathStyle: true, Anonymous: true, Region: "us-east-1"})
	if err != nil {
		t.Fatalf("s3.Open: %v", err)
	}
	defer bucket.Close()

	for _, tc := range []struct {
		name string
		src  *source.Source
	}{{"local", dir}, {"s3", bucket}} {
		_, err := refresh.Prepare(ctx, refresh.Request{
			Source:             tc.src,
			DatasetDir:         ds,
			BaseManifestSHA256: strings.Repeat("0", 64),
			Prefix:             []byte("f/"),
			MaxRowBytes:        1 << 20,
		})
		if !errors.Is(err, listing.ErrUnsupported) {
			t.Errorf("Prepare of a %s source: %v, want listing.ErrUnsupported", tc.name, err)
		}
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("%d requests to the bucket, want none", n)
	}

	if err := refresh.Prune(ctx, ds, nil); !errors.Is(err, listing.ErrUnsupported) {
		t.Errorf("Prune: %v, want listing.ErrUnsupported", err)
	}
}

// openWindowsRoot opens the directory at path as local.Open asks a
// program to on Windows.
func openWindowsRoot(t *testing.T, path string) *os.File {
	t.Helper()
	name, err := windows.UTF16PtrFromString(path)
	if err != nil {
		t.Fatal(err)
	}
	h, err := windows.CreateFile(name, windows.FILE_GENERIC_READ,
		windows.FILE_SHARE_READ|windows.FILE_SHARE_WRITE|windows.FILE_SHARE_DELETE,
		nil, windows.OPEN_EXISTING, windows.FILE_FLAG_BACKUP_SEMANTICS|windows.FILE_FLAG_OPEN_REPARSE_POINT, 0)
	if err != nil {
		t.Fatal(err)
	}
	f := os.NewFile(uintptr(h), path)
	t.Cleanup(func() { f.Close() })
	return f
}
