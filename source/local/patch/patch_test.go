// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package patch_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"syscall"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/reader/view"
	"github.com/varveio/swath/source"
	"github.com/varveio/swath/source/local"
	"github.com/varveio/swath/source/local/patch"
)

// partName is where the tests write a part: the first part of a dataset
// directory whose manifest the test builds from the Result.
var partName = filepath.Join("data", "part-00000.parquet")

// TestCaptureLiveDirectory: a live walk of a directory, an empty one included,
// is written as one part that opens as the only part of a SeekParquet
// dataset built from the Result, and holds the walk's rows in key order
// with every value the walk reported and a symbolic link's target; the
// caller's emit receives every batch of that walk.
func TestCaptureLiveDirectory(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	for _, dir := range []string{"a", "a/inner", "a0", "empty"} {
		if err := os.Mkdir(filepath.Join(root, dir), 0o700); err != nil {
			t.Fatal(err)
		}
	}
	for _, file := range []string{"a/inner/z", "a/a", "a0/other", "a!"} {
		if err := os.WriteFile(filepath.Join(root, file), []byte("entry"), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Link(filepath.Join(root, "a/a"), filepath.Join(root, "a/linked")); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink("inner/z", filepath.Join(root, "a/link")); err != nil {
		t.Fatal(err)
	}
	src := openSource(t, root)

	for _, tc := range []struct {
		prefix string
		keys   []string
	}{
		{"a/", []string{"a/", "a/a", "a/inner/", "a/inner/z", "a/link", "a/linked"}},
		{"empty/", []string{"empty/"}},
	} {
		t.Run(tc.prefix, func(t *testing.T) {
			capture := newCapture(t, src, tc.prefix, 1<<20)
			walked := map[string]string{}
			summary, err := capture.Walk(ctx, listing.WalkRequest{Prefix: []byte(tc.prefix), Workers: 4}, func(batch listing.WalkBatch) error {
				for _, e := range batch.Entries {
					if e.Kind == listing.KindSymlink {
						target, err := os.Readlink(filepath.Join(root, string(e.Key)))
						if err != nil {
							return err
						}
						e.LinkTarget = []byte(target)
					}
					walked[string(e.Key)] = describe(e)
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}

			dir := datasetDir(t)
			res, err := capture.Write(ctx, filepath.Join(dir, partName))
			if err != nil {
				t.Fatal(err)
			}
			n := int64(len(tc.keys))
			if res.Directory == nil || string(res.Directory.Key) != tc.prefix || res.Directory.Start != 0 || res.Directory.End != n ||
				res.Rows != n || len(res.Ancestors) != 0 ||
				!res.Started.Equal(*summary.Evidence.Started) || !res.Finished.Equal(*summary.Evidence.Finished) {
				t.Fatalf("Result = %+v, directory %+v; want %d rows of %q in the window %v to %v",
					res, res.Directory, n, tc.prefix, summary.Evidence.Started, summary.Evidence.Finished)
			}
			checkFile(t, filepath.Join(dir, partName), res)

			keys := slices.Sorted(maps.Keys(walked))
			if !slices.Equal(keys, tc.keys) {
				t.Fatalf("walked keys %q, want %q", keys, tc.keys)
			}
			var want []string
			for _, key := range keys {
				want = append(want, walked[key])
			}
			if got := readPart(t, dir, res); !slices.Equal(got, want) {
				t.Fatalf("part rows:\n%q\nwant the walk's:\n%q", got, want)
			}
		})
	}
}

// TestCaptureAncestors: ancestors added beside the directory's walk come
// first in the part, one row each, and the directory's rows after them; a
// walk that found the directory absent writes the ancestors alone, and none
// at all without them.
func TestCaptureAncestors(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "a", "b", "c", "d"), 0o700); err != nil {
		t.Fatal(err)
	}
	src := openSource(t, root)
	lookup := func(key string) listing.Entry {
		t.Helper()
		got, err := src.Lookup(ctx, []byte(key))
		if err != nil || got.Entry == nil {
			t.Fatalf("Lookup(%q) = %+v, %v", key, got, err)
		}
		return *got.Entry
	}

	t.Run("present", func(t *testing.T) {
		capture := newCapture(t, src, "a/b/c/", 1<<20)
		for _, key := range []string{"a/b/", "a/"} {
			if err := capture.AddAncestor(ctx, []byte(key)); err != nil {
				t.Fatal(err)
			}
		}
		if _, err := capture.Walk(ctx, listing.WalkRequest{Prefix: []byte("a/b/c/")}, nil); err != nil {
			t.Fatal(err)
		}
		dir := datasetDir(t)
		res, err := capture.Write(ctx, filepath.Join(dir, partName))
		if err != nil {
			t.Fatal(err)
		}
		want := []patch.Range{{Key: []byte("a/"), Start: 0, End: 1}, {Key: []byte("a/b/"), Start: 1, End: 2}}
		if res.Rows != 4 || res.Directory == nil || string(res.Directory.Key) != "a/b/c/" || res.Directory.Start != 2 || res.Directory.End != 4 ||
			fmt.Sprint(res.Ancestors) != fmt.Sprint(want) {
			t.Fatalf("Result = %+v, directory %+v; want ancestors %v then the directory at rows 2 to 4", res, res.Directory, want)
		}
		checkFile(t, filepath.Join(dir, partName), res)

		got := readPart(t, dir, res)
		wantRows := []string{describe(lookup("a/")), describe(lookup("a/b/")), describe(lookup("a/b/c/")), describe(lookup("a/b/c/d/"))}
		if !slices.Equal(got, wantRows) {
			t.Fatalf("part rows:\n%q\nwant:\n%q", got, wantRows)
		}
	})

	t.Run("absent", func(t *testing.T) {
		capture := newCapture(t, src, "a/b/gone/", 1<<20)
		if err := capture.AddAncestor(ctx, []byte("a/b/")); err != nil {
			t.Fatal(err)
		}
		summary, err := capture.Walk(ctx, listing.WalkRequest{Prefix: []byte("a/b/gone/")}, nil)
		if !errors.Is(err, listing.ErrNotFound) {
			t.Fatalf("Walk of a missing directory = %v, want listing.ErrNotFound", err)
		}
		dir := datasetDir(t)
		res, err := capture.Write(ctx, filepath.Join(dir, partName))
		if err != nil {
			t.Fatal(err)
		}
		if res.Directory != nil || res.Rows != 1 || fmt.Sprint(res.Ancestors) != fmt.Sprint([]patch.Range{{Key: []byte("a/b/"), Start: 0, End: 1}}) ||
			!res.Started.Equal(*summary.Evidence.Started) {
			t.Fatalf("Result = %+v, directory %+v; want the ancestor alone and no directory", res, res.Directory)
		}
		checkFile(t, filepath.Join(dir, partName), res)
		if got := readPart(t, dir, res); !slices.Equal(got, []string{describe(lookup("a/b/"))}) {
			t.Fatalf("part rows = %q, want the ancestor's", got)
		}

		bare := newCapture(t, src, "a/b/gone/", 1<<20)
		if _, err := bare.Walk(ctx, listing.WalkRequest{Prefix: []byte("a/b/gone/")}, nil); !errors.Is(err, listing.ErrNotFound) {
			t.Fatalf("Walk of a missing directory = %v, want listing.ErrNotFound", err)
		}
		dir = datasetDir(t)
		res, err = bare.Write(ctx, filepath.Join(dir, partName))
		if err != nil || res.Directory != nil || res.Rows != 0 || res.Started.IsZero() {
			t.Fatalf("Write = %+v, %v; want no directory, no part and the walk's window", res, err)
		}
		assertNothingWritten(t, filepath.Join(dir, partName))
	})
}

// TestAddAncestorRefuses: a key that is not a directory above the walked
// one, one added twice, a directory that is not there and one past the
// budget are refused, and the walk's rows share what the ancestor took of
// the budget.
func TestAddAncestorRefuses(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "a", "b", "c"), 0o700); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(root, "a", "f"), nil, 0o600); err != nil {
		t.Fatal(err)
	}
	src := openSource(t, root)

	capture := newCapture(t, src, "a/b/c/", 128+4+128+1)
	if err := capture.AddAncestor(ctx, []byte("a/b/")); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		key  string
		want error
	}{
		{"a/b/", listing.ErrInvalidRequest},
		{"a/b/c/", listing.ErrInvalidRequest},
		{"a/x/", listing.ErrInvalidRequest},
		{"a/b", listing.ErrInvalidRequest},
		{"a/", patch.ErrBudget},
	} {
		if err := capture.AddAncestor(ctx, []byte(tc.key)); !errors.Is(err, tc.want) {
			t.Errorf("AddAncestor(%q) = %v, want %v", tc.key, err, tc.want)
		}
	}
	if _, err := capture.Walk(ctx, listing.WalkRequest{Prefix: []byte("a/b/c/")}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := capture.Write(ctx, filepath.Join(t.TempDir(), "part.parquet")); !errors.Is(err, patch.ErrBudget) {
		t.Fatalf("Write past the budget the ancestor shares = %v, want patch.ErrBudget", err)
	}

	gone := newCapture(t, src, "a/gone/c/", 1<<20)
	if err := gone.AddAncestor(ctx, []byte("a/gone/")); !errors.Is(err, listing.ErrNotFound) {
		t.Errorf("AddAncestor of a missing directory = %v, want listing.ErrNotFound", err)
	}
	file := newCapture(t, src, "a/f/c/", 1<<20)
	if err := file.AddAncestor(ctx, []byte("a/f/")); !errors.Is(err, listing.ErrNotFound) {
		t.Errorf("AddAncestor of a file's name = %v, want listing.ErrNotFound", err)
	}
}

// TestNewRefuses: a listing that records no metadata tier, or whose tier
// or columns a capture does not read, is refused before any walk.
func TestNewRefuses(t *testing.T) {
	src := openSource(t, t.TempDir())
	for _, tc := range []struct {
		name      string
		collected *reader.Collected
	}{
		{"nothing recorded", nil},
		{"no tier", &reader.Collected{Columns: []string{"link_target"}}},
		{"the links tier", &reader.Collected{Metadata: new("links")}},
		{"an unknown tier", &reader.Collected{Metadata: new("xattrs")}},
		{"another column", &reader.Collected{Metadata: new("stat"), Columns: []string{"link_target", "owner_id"}}},
		{"link targets at the names tier", &reader.Collected{Metadata: new("names"), Columns: []string{"link_target"}}},
	} {
		if _, err := patch.New(src, []byte("a/"), 1<<20, tc.collected); !errors.Is(err, patch.ErrRefused) {
			t.Errorf("%s: New = %v, want patch.ErrRefused", tc.name, err)
		}
	}
	if _, err := patch.New(nil, []byte("a/"), 1<<20, &listed); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Errorf("New without a source = %v, want listing.ErrInvalidRequest", err)
	}
}

// TestCaptureWalkRefuses: a capture walks its own prefix, once, and a
// capture that did not walk writes nothing.
func TestCaptureWalkRefuses(t *testing.T) {
	ctx := context.Background()
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "a", "b"), 0o700); err != nil {
		t.Fatal(err)
	}
	src := openSource(t, root)

	capture := newCapture(t, src, "a/", 1<<20)
	path := filepath.Join(t.TempDir(), "part.parquet")
	if _, err := capture.Write(ctx, path); !errors.Is(err, patch.ErrIncomplete) {
		t.Fatalf("Write before Walk = %v, want patch.ErrIncomplete", err)
	}
	if _, err := capture.Walk(ctx, listing.WalkRequest{Prefix: []byte("a/b/")}, nil); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Fatalf("Walk of another prefix = %v, want listing.ErrInvalidRequest", err)
	}
	if _, err := capture.Walk(ctx, listing.WalkRequest{Prefix: []byte("a/")}, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := capture.Walk(ctx, listing.WalkRequest{Prefix: []byte("a/")}, nil); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Fatalf("a second Walk = %v, want listing.ErrInvalidRequest", err)
	}
	assertNothingWritten(t, path)
}

func openSource(t *testing.T, root string) *source.Source {
	t.Helper()
	dir, err := os.OpenFile(root, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dir.Close() })
	src, err := local.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() })
	return src
}

// datasetDir is a dataset directory with its empty data directory.
func datasetDir(t *testing.T) string {
	t.Helper()
	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "data"), 0o700); err != nil {
		t.Fatal(err)
	}
	return dir
}

// listed is what a default local listing collects: the stat tier and
// symbolic links' targets.
var listed = reader.Collected{Metadata: new("stat"), Columns: []string{"link_target"}}

// newCapture is a capture of prefix in src for a default local listing.
func newCapture(t *testing.T, src *source.Source, prefix string, budget int64) *patch.Capture {
	t.Helper()
	capture, err := patch.New(src, []byte(prefix), budget, &listed)
	if err != nil {
		t.Fatal(err)
	}
	return capture
}

// describe is every value of e, comparable as text.
func describe(e listing.Entry) string {
	s := fmt.Sprintf("%q %s", e.Key, e.Kind)
	if e.Size != nil {
		s += fmt.Sprintf(" size=%d", *e.Size)
	}
	if e.AllocatedBytes != nil {
		s += fmt.Sprintf(" allocated=%d", *e.AllocatedBytes)
	}
	if e.LastModified != nil {
		s += fmt.Sprintf(" mtime=%d", e.LastModified.UnixMicro())
	}
	if e.StorageClass != nil {
		s += fmt.Sprintf(" class=%s", *e.StorageClass)
	}
	if e.Device != nil {
		s += fmt.Sprintf(" dev=%d", *e.Device)
	}
	if e.Inode != nil {
		s += fmt.Sprintf(" inode=%d", *e.Inode)
	}
	if e.Links != nil {
		s += fmt.Sprintf(" links=%d", *e.Links)
	}
	if e.LinkTarget != nil {
		s += fmt.Sprintf(" target=%q", e.LinkTarget)
	}
	return s
}

// checkFile checks the Result's size and digest against the file.
func checkFile(t *testing.T, path string, res patch.Result) {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256(b)
	if int64(len(b)) != res.Bytes || hex.EncodeToString(sum[:]) != res.SHA256 {
		t.Fatalf("Result: %d bytes, sha256 %s; the file has %d, %x", res.Bytes, res.SHA256, len(b), sum)
	}
}

// readPart opens the part in dir as the one part of a SeekParquet dataset
// (openPart) and returns its rows in key order.
func readPart(t *testing.T, dir string, res patch.Result) []string {
	t.Helper()
	ctx := context.Background()
	inv, err := view.Open(openPart(t, dir, res))
	if err != nil {
		t.Fatal(err)
	}
	var rows []string
	var last []byte
	if _, err := inv.Walk(ctx, listing.WalkRequest{Workers: 1}, func(batch listing.WalkBatch) error {
		for _, e := range batch.Entries {
			if rows != nil && bytes.Compare(last, e.Key) >= 0 {
				return fmt.Errorf("key %q follows %q", e.Key, last)
			}
			last = bytes.Clone(e.Key)
			rows = append(rows, describe(e))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	return rows
}

// openPart opens the part in dir as the one part of a SeekParquet dataset
// whose manifest it writes from res. The manifest's swath extension holds
// only what an inventory view needs to open it: the version and a scope.
func openPart(t *testing.T, dir string, res patch.Result) *reader.Dataset {
	t.Helper()
	ctx := context.Background()
	manifest, err := seekparquet.MarshalManifest(seekparquet.Manifest{
		Key:        seekparquet.Key{Column: "key", Unique: true},
		Version:    seekparquet.SupportedVersions()[0],
		SchemaID:   string(reader.LocalV1),
		Extensions: fmt.Appendf(nil, `{"swath":{"version":%d,"scope":{"kind":"whole"}}}`, reader.MetadataVersion),
		Parts: []seekparquet.PartEntry{{
			File:   seekparquet.PartFile{Path: filepath.ToSlash(partName), Rows: res.Rows, Bytes: res.Bytes, SHA256: res.SHA256},
			Rows:   res.Rows,
			MinKey: res.MinKey, MaxKey: res.MaxKey,
		}},
	})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, seekparquet.ManifestName), manifest, 0o600); err != nil {
		t.Fatal(err)
	}

	d, err := reader.OpenDir(ctx, dir, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	if err := d.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}
	return d
}

// assertNothingWritten checks that path does not exist and that its
// directory holds no temporary file either.
func assertNothingWritten(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s exists or could not be checked: %v", path, err)
	}
	names, err := os.ReadDir(filepath.Dir(path))
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	if len(names) != 0 {
		t.Fatalf("%s holds %v", filepath.Dir(path), names)
	}
}
