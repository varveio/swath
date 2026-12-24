// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/objfile"
)

// TestFetch: a file of several ranges is copied whole and its copy removed
// when done, but for one staged; a copy has a name of its own in the
// directory whatever its key, and what is not the manifest's file, or no
// longer the one first opened, is refused.
func TestFetch(t *testing.T) {
	big := make([]byte, 9<<20+7)
	_, _ = rand.NewChaCha8([32]byte{}).Read(big)
	sum := func(b []byte) string { return fmt.Sprintf("%x", md5.Sum(b)) }
	bucket := importertest.Bucket{"d/big": big, `d/x\..\..\a:b`: []byte("ab"), "d/none": {}}
	files := []importer.File{
		{Key: "d/big", MD5: sum(big)}, {Key: `d/x\..\..\a:b`, Size: 2}, {Key: "d/none"},
		{Key: "d/big", MD5: sum(nil)}, {Key: "d/big", Size: 3}, {Key: "d/gone"},
	}
	dir := filepath.Join(t.TempDir(), "copies")
	f, err := importer.NewFetcher("s3://inv", bucket, files, dir)
	if err != nil {
		t.Fatal(err)
	}
	for i, file := range files[:3] {
		for range 2 { // read again
			done, err := f.Fetch(t.Context(), i)
			if err != nil {
				t.Fatal(err)
			}
			path := files[i].Path
			if b, err := os.ReadFile(path); err != nil || !bytes.Equal(b, bucket[file.Key]) || filepath.Dir(path) != dir {
				t.Errorf("%s: %d bytes at %s, %v", file.Key, len(b), path, err)
			}
			if err := done(); err != nil || files[i].Path != "" {
				t.Errorf("%s: %v, path %q", file.Key, err, files[i].Path)
			}
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("%s: its copy is left: %v", file.Key, err)
			}
		}
	}
	for i, want := range map[int]string{3: "MD5 " + sum(big), 4: "the manifest says 3", 5: "s3://inv/d/gone: "} {
		if _, err := f.Fetch(t.Context(), i); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", files[i].Key, err, want)
		}
	}
	bucket["d/big"] = append([]byte("x"), big[1:]...)
	if _, err := f.Fetch(t.Context(), 0); !errors.Is(err, objfile.ErrObjectChanged) {
		t.Errorf("a file replaced since: %v", err)
	}
	if err := f.Stage(t.Context()); err == nil {
		t.Error("staged, a file gone")
	}

	files = files[1:3]
	if f, err = importer.NewFetcher("s3://inv", bucket, files, dir); err != nil {
		t.Fatal(err)
	}
	if err := f.Stage(t.Context()); err != nil {
		t.Fatal(err)
	}
	done, err := f.Fetch(t.Context(), 0)
	if err == nil {
		err = done()
	}
	if b, rerr := os.ReadFile(files[0].Path); err != nil || rerr != nil || string(b) != "ab" {
		t.Errorf("a staged file: %q, %v, %v", b, err, rerr)
	}
}

// cancelling cancels a fetch once its file is open.
type cancelling struct {
	importertest.Bucket
	cancel context.CancelCauseFunc
}

func (c cancelling) Open(ctx context.Context, name string) (objfile.Object, error) {
	defer c.cancel(errors.New("enough"))
	return c.Bucket.Open(ctx, name)
}

// TestFetchCanceled: a copy cut short is no copy, and its cause is told.
func TestFetchCanceled(t *testing.T) {
	ctx, cancel := context.WithCancelCause(t.Context())
	files := []importer.File{{Key: "a"}}
	f, err := importer.NewFetcher("gs://b", cancelling{importertest.Bucket{"a": []byte("a")}, cancel}, files, t.TempDir())
	if err != nil {
		t.Fatal(err)
	}
	for range 2 { // while it is read, then before it is opened
		if _, err := f.Fetch(ctx, 0); err == nil || !strings.Contains(err.Error(), "enough") || files[0].Path != "" {
			t.Errorf("%v, a copy at %q", err, files[0].Path)
		}
	}
}
