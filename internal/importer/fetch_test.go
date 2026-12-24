// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer_test

import (
	"bytes"
	"context"
	"crypto/md5"
	"errors"
	"fmt"
	"io"
	"math/rand/v2"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"testing/synctest"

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
		{Key: "d/big", MD5: sum(nil)}, {Key: "d/big", Size: 3}, {Key: "d/gone"}, {Key: "d/none", Size: -1},
	}
	dir := filepath.Join(t.TempDir(), "copies")
	f, err := importer.NewFetcher("s3://inv", bucket, files, dir)
	if err != nil {
		t.Fatal(err)
	}
	for i, file := range files[:3] {
		for range 2 { // read again
			done, err := f.Fetch(t.Context(), []int{i})
			if err != nil {
				t.Fatal(err)
			}
			path := files[i].Path
			if b, err := os.ReadFile(path); err != nil || !bytes.Equal(b, bucket[file.Key]) || filepath.Dir(path) != dir {
				t.Errorf("%s: %d bytes at %s, %v", file.Key, len(b), path, err)
			}
			done()
			if _, err := os.Stat(path); !errors.Is(err, os.ErrNotExist) || files[i].Path != "" {
				t.Errorf("%s: its copy is left at %q: %v", file.Key, files[i].Path, err)
			}
		}
	}
	for i, want := range map[int]string{3: "MD5 " + sum(big), 4: "the manifest says 3", 5: "s3://inv/d/gone: ", 6: "the manifest says -1"} {
		if _, err := f.Fetch(t.Context(), []int{i}); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want %q", files[i].Key, err, want)
		}
	}
	bucket["d/big"] = append([]byte("x"), big[1:]...)
	if _, err := f.Fetch(t.Context(), []int{0}); !errors.Is(err, objfile.ErrObjectChanged) {
		t.Errorf("a file replaced since: %v", err)
	}
	if err := f.Stage(t.Context()); err == nil {
		t.Error("staged, a file gone")
	}
	if left, err := os.ReadDir(dir); err != nil || len(left) != 0 {
		t.Errorf("failures left %v, %v", left, err)
	}

	files = []importer.File{{Key: files[1].Key, Size: 2}, {Key: files[2].Key}}
	if f, err = importer.NewFetcher("s3://inv", bucket, files, t.TempDir()); err != nil {
		t.Fatal(err)
	}
	if err := f.Stage(t.Context()); err != nil {
		t.Fatal(err)
	}
	done, err := f.Fetch(t.Context(), []int{0})
	if err != nil {
		t.Fatal(err)
	}
	done()
	if b, err := os.ReadFile(files[0].Path); err != nil || string(b) != "ab" {
		t.Errorf("a staged file: %q, %v", b, err)
	}
}

// held is a bucket whose opens, and each object's reads, are told and held:
// an open until open is closed, a read until its context is done.
type held struct {
	importertest.Bucket
	opened, read chan struct{}
	open         chan struct{}
}

func (h held) Open(ctx context.Context, name string) (objfile.Object, error) {
	h.opened <- struct{}{}
	<-h.open
	obj, err := h.Bucket.Open(ctx, name)
	return heldObject{obj, h, ctx}, err
}

type heldObject struct {
	objfile.Object
	h   held
	ctx context.Context
}

func (o heldObject) WithContext(ctx context.Context) io.ReaderAt {
	o.ctx = ctx
	return o
}

func (o heldObject) ReadAt([]byte, int64) (int, error) {
	o.h.read <- struct{}{}
	<-o.ctx.Done()
	return 0, context.Cause(o.ctx)
}

// TestFetchCanceled: a fetch canceled with every request made, and more to
// make, ends with the cause and no copy, and the requests can be made again.
func TestFetchCanceled(t *testing.T) { synctest.Test(t, testFetchCanceled) }

func testFetchCanceled(t *testing.T) {
	const requests = 32
	h := held{importertest.Bucket{"a": make([]byte, (requests+1)*4<<20)}, make(chan struct{}, 2), make(chan struct{}, 2*requests+2), make(chan struct{})}
	close(h.open)
	files, dir := []importer.File{{Key: "a"}}, t.TempDir()
	f, err := importer.NewFetcher("gs://b", h, files, dir)
	if err != nil {
		t.Fatal(err)
	}
	for range 2 {
		ctx, cancel := context.WithCancelCause(t.Context())
		done := make(chan error)
		go func() {
			_, err := f.Fetch(ctx, []int{0})
			done <- err
		}()
		synctest.Wait()
		n := len(h.read)
		if n != requests {
			t.Errorf("%d requests at once, want %d", n, requests)
		}
		for range n {
			<-h.read
		}
		cancel(errors.New("enough"))
		if err := <-done; err == nil || !strings.Contains(err.Error(), "enough") || files[0].Path != "" || len(h.read) != 0 {
			t.Errorf("%v, a copy at %q, %d requests too many", err, files[0].Path, len(h.read))
		}
		if left, err := os.ReadDir(dir); err != nil || len(left) != 0 {
			t.Errorf("left %v, %v", left, err)
		}
	}
}

// late is a bucket whose missing objects are found missing last.
type late struct{ importertest.Bucket }

func (l late) Open(ctx context.Context, name string) (objfile.Object, error) {
	if l.Bucket[name] == nil {
		synctest.Wait()
	}
	return l.Bucket.Open(ctx, name)
}

// TestFetchFails: of files fetched together, one that fails leaves none.
func TestFetchFails(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		files, dir := []importer.File{{Key: "a"}, {Key: "gone"}}, t.TempDir()
		f, err := importer.NewFetcher("s3://inv", late{importertest.Bucket{"a": []byte("a")}}, files, dir)
		if err != nil {
			t.Fatal(err)
		}
		if _, err := f.Fetch(t.Context(), []int{0, 1}); !errors.Is(err, os.ErrNotExist) || files[0].Path != "" {
			t.Errorf("%v, a copy at %q", err, files[0].Path)
		}
		if left, err := os.ReadDir(dir); err != nil || len(left) != 0 {
			t.Errorf("left %v, %v", left, err)
		}
	})
}

// TestStageBounded: at most 8 files are staged at once.
func TestStageBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		h := held{importertest.Bucket{}, make(chan struct{}, 100), nil, make(chan struct{})}
		f, err := importer.NewFetcher("s3://inv", h, make([]importer.File, 100), t.TempDir())
		if err != nil {
			t.Fatal(err)
		}
		done := make(chan error)
		go func() { done <- f.Stage(t.Context()) }()
		synctest.Wait()
		if n := len(h.opened); n != 8 {
			t.Errorf("%d files staged at once, want 8", n)
		}
		close(h.open)
		if err := <-done; err == nil {
			t.Error("staged files that are not there")
		}
	})
}
