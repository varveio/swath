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
	"time"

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
// with every value the walk reported.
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
			capture := newCapture(t, tc.prefix, 1<<20)
			walked := map[string]string{}
			summary, err := src.Walk(ctx, listing.WalkRequest{Prefix: []byte(tc.prefix), Workers: 4}, func(batch listing.WalkBatch) error {
				for _, e := range batch.Entries {
					walked[string(e.Key)] = describe(e)
				}
				return capture.Add(batch)
			})
			if err != nil {
				t.Fatal(err)
			}

			dir := datasetDir(t)
			res, err := capture.Write(ctx, filepath.Join(dir, partName), summary, nil)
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
		capture := newCapture(t, "a/b/c/", 1<<20)
		for _, key := range []string{"a/b/", "a/"} {
			if err := capture.AddAncestor(lookup(key)); err != nil {
				t.Fatal(err)
			}
		}
		summary, err := src.Walk(ctx, listing.WalkRequest{Prefix: []byte("a/b/c/")}, capture.Add)
		dir := datasetDir(t)
		res, err := capture.Write(ctx, filepath.Join(dir, partName), summary, err)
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
		capture := newCapture(t, "a/b/gone/", 1<<20)
		if err := capture.AddAncestor(lookup("a/b/")); err != nil {
			t.Fatal(err)
		}
		summary, err := src.Walk(ctx, listing.WalkRequest{Prefix: []byte("a/b/gone/")}, capture.Add)
		if !errors.Is(err, listing.ErrNotFound) {
			t.Fatalf("Walk of a missing directory = %v, want listing.ErrNotFound", err)
		}
		dir := datasetDir(t)
		res, err := capture.Write(ctx, filepath.Join(dir, partName), summary, err)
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

		bare := newCapture(t, "a/b/gone/", 1<<20)
		summary, err = src.Walk(ctx, listing.WalkRequest{Prefix: []byte("a/b/gone/")}, bare.Add)
		dir = datasetDir(t)
		res, err = bare.Write(ctx, filepath.Join(dir, partName), summary, err)
		if err != nil || res.Directory != nil || res.Rows != 0 || res.Started.IsZero() {
			t.Fatalf("Write = %+v, %v; want no directory, no part and the walk's window", res, err)
		}
		assertNothingWritten(t, filepath.Join(dir, partName))
	})
}

// TestAddAncestorRefuses: a row that is not a directory above the walked
// one, one added twice and one past the budget are refused, and the walk's
// rows share what the ancestor took of the budget.
func TestAddAncestorRefuses(t *testing.T) {
	capture := newCapture(t, "a/b/c/", 128+4+128+1)
	if err := capture.AddAncestor(entry("a/b/", listing.KindDir)); err != nil {
		t.Fatal(err)
	}
	for _, tc := range []struct {
		entry listing.Entry
		want  error
	}{
		{entry("a/b/", listing.KindDir), listing.ErrInvalidRequest},
		{entry("a/b/c/", listing.KindDir), listing.ErrInvalidRequest},
		{entry("a/x/", listing.KindDir), listing.ErrInvalidRequest},
		{entry("a/b", listing.KindFile), listing.ErrInvalidRequest},
		{entry("a/", listing.KindDir), patch.ErrBudget},
	} {
		if err := capture.AddAncestor(tc.entry); !errors.Is(err, tc.want) {
			t.Errorf("AddAncestor(%q) = %v, want %v", tc.entry.Key, err, tc.want)
		}
	}

	if err := capture.Add(listing.WalkBatch{Entries: []listing.Entry{entry("a/b/c/", listing.KindDir)}}); !errors.Is(err, patch.ErrBudget) {
		t.Fatalf("Add past the budget the ancestor shares = %v, want patch.ErrBudget", err)
	}
}

// TestCaptureRejectsIncompleteWalk: a walk that is not evidence of the
// whole directory, or a row the part cannot hold, writes nothing.
func TestCaptureRejectsIncompleteWalk(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	complete := listing.WalkSummary{Complete: true, Entries: 1, Evidence: listing.Evidence{Started: &now, Finished: &now, Unlocated: new(int64)}}
	two := complete
	two.Entries = 2
	unlocated := complete
	unlocated.Evidence.Unlocated = nil
	self := entry("a/", listing.KindDir)
	noLinks := self
	noLinks.Links = nil
	for _, tc := range []struct {
		name    string
		batch   listing.WalkBatch
		summary listing.WalkSummary
		walkErr error
		budget  int64
		want    error
	}{
		{"unfinished", listing.WalkBatch{Entries: []listing.Entry{self}}, listing.WalkSummary{}, nil, 1024, patch.ErrIncomplete},
		{"failed", listing.WalkBatch{Entries: []listing.Entry{self}}, complete, listing.ErrUnavailable, 1024, patch.ErrIncomplete},
		{"not found after rows", listing.WalkBatch{Entries: []listing.Entry{self}}, complete, listing.ErrNotFound, 1024, patch.ErrIncomplete},
		{"unread", listing.WalkBatch{Entries: []listing.Entry{self}, Unread: []listing.Unread{{Key: []byte("a/restricted/"), Reason: listing.ErrAuth}}}, complete, nil, 1024, patch.ErrIncomplete},
		{"unlocated", listing.WalkBatch{Entries: []listing.Entry{self}}, unlocated, nil, 1024, patch.ErrIncomplete},
		{"miscounted", listing.WalkBatch{Entries: []listing.Entry{self}}, two, nil, 1024, patch.ErrIncomplete},
		{"missing self", listing.WalkBatch{Entries: []listing.Entry{entry("a/sub/", listing.KindDir)}}, complete, nil, 1024, patch.ErrIncomplete},
		{"no link count", listing.WalkBatch{Entries: []listing.Entry{noLinks}}, complete, nil, 1024, patch.ErrIncomplete},
		{"special file", listing.WalkBatch{Entries: []listing.Entry{self, entry("a/fifo", listing.KindOther)}}, two, nil, 1024, listing.ErrUnsupported},
		{"unknown kind", listing.WalkBatch{Entries: []listing.Entry{self, entry("a/what", listing.KindUnknown)}}, two, nil, 1024, listing.ErrUnsupported},
		{"lexical sibling", listing.WalkBatch{Entries: []listing.Entry{self, entry("a0/", listing.KindDir)}}, two, nil, 1024, listing.ErrInvalidRequest},
		{"budget", listing.WalkBatch{Entries: []listing.Entry{self}}, complete, nil, 129, patch.ErrBudget},
	} {
		t.Run(tc.name, func(t *testing.T) {
			capture := newCapture(t, "a/", tc.budget)
			_ = capture.Add(tc.batch)
			path := filepath.Join(t.TempDir(), "part.parquet")
			if _, err := capture.Write(ctx, path, tc.summary, tc.walkErr); !errors.Is(err, tc.want) {
				t.Fatalf("Write = %v, want %v", err, tc.want)
			}
			assertNothingWritten(t, path)
		})
	}
}

// TestCaptureWriteFailureLeavesNothing: a part the writer refuses, here
// for a link target longer than the schema holds, leaves neither the part
// nor its temporary file.
func TestCaptureWriteFailureLeavesNothing(t *testing.T) {
	capture := newCapture(t, "a/", 1<<20)
	link := entry("a/link", listing.KindSymlink)
	link.LinkTarget = bytes.Repeat([]byte("x"), 5000)
	if err := capture.Add(listing.WalkBatch{Entries: []listing.Entry{entry("a/", listing.KindDir), link}}); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	summary := listing.WalkSummary{Complete: true, Entries: 2, Evidence: listing.Evidence{Started: &now, Finished: &now, Unlocated: new(int64)}}

	path := filepath.Join(t.TempDir(), "part.parquet")
	if _, err := capture.Write(context.Background(), path, summary, nil); err == nil {
		t.Fatal("Write of an over-long link target succeeded")
	}
	assertNothingWritten(t, path)
}

// TestCaptureCancelCopyAndExisting: Write honours a cancelled ctx and
// leaves nothing, refuses a path that exists, and writes the values Add
// copied, not the batch's after the walk reused it.
func TestCaptureCancelCopyAndExisting(t *testing.T) {
	capture := newCapture(t, "a/", 1024)
	self := entry("a/", listing.KindDir)
	if err := capture.Add(listing.WalkBatch{Entries: []listing.Entry{self}}); err != nil {
		t.Fatal(err)
	}
	self.Key[0] = 'x'
	*self.AllocatedBytes = 9
	*self.Device = 12
	now := time.Now()
	summary := listing.WalkSummary{Complete: true, Entries: 1, Evidence: listing.Evidence{Started: &now, Finished: &now, Unlocated: new(int64)}}

	dir := datasetDir(t)
	path := filepath.Join(dir, partName)
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := capture.Write(cancelled, path, summary, nil); !errors.Is(err, context.Canceled) {
		t.Fatalf("Write = %v, want context cancellation", err)
	}
	assertNothingWritten(t, path)

	ctx := context.Background()
	res, err := capture.Write(ctx, path, summary, nil)
	if err != nil {
		t.Fatal(err)
	}
	if got := readPart(t, dir, res); !slices.Equal(got, []string{describe(entry("a/", listing.KindDir))}) {
		t.Fatalf("part rows = %q, want the values before reuse", got)
	}

	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := capture.Write(ctx, path, summary, nil); !errors.Is(err, os.ErrExist) {
		t.Fatalf("Write over an existing file = %v, want os.ErrExist", err)
	}
	if after, err := os.ReadFile(path); err != nil || string(after) != string(before) {
		t.Fatalf("the existing file changed: %v", err)
	}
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

func newCapture(t *testing.T, prefix string, budget int64) *patch.Capture {
	t.Helper()
	capture, err := patch.New([]byte(prefix), budget)
	if err != nil {
		t.Fatal(err)
	}
	return capture
}

// entry is a row with every stat value a part needs, zero.
func entry(key string, kind listing.Kind) listing.Entry {
	return listing.Entry{
		Key: []byte(key), Kind: kind, Size: new(int64), AllocatedBytes: new(int64),
		Device: new(uint64), Inode: new(uint64), Links: new(uint32), LastModified: new(time.UnixMicro(1_700_000_000_000_000)),
	}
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
// whose manifest it writes from res, and returns its rows in key order.
// The manifest's swath extension holds only what an inventory view needs
// to open it: the version and a scope.
func readPart(t *testing.T, dir string, res patch.Result) []string {
	t.Helper()
	ctx := context.Background()
	manifest, err := seekparquet.MarshalManifest(seekparquet.Manifest{
		Key:        seekparquet.Key{Column: "key", Unique: true},
		Version:    seekparquet.SupportedVersions()[0],
		SchemaID:   string(reader.LocalV1),
		Extensions: fmt.Appendf(nil, `{"swath":{"version":%d,"scope":{"kind":"whole"}}}`, reader.MetadataVersion),
		Parts: []seekparquet.PartInfo{{
			Path: filepath.ToSlash(partName), Rows: res.Rows, Bytes: res.Bytes,
			MinKey: res.MinKey, MaxKey: res.MaxKey, SHA256: res.SHA256,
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
	inv, err := view.Open(d)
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
