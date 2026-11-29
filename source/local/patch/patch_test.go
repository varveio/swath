// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package patch_test

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"syscall"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/reader/view"
	"github.com/varveio/swath/source/local"
	"github.com/varveio/swath/source/local/patch"
)

func TestCaptureLiveFolder(t *testing.T) {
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
	dir, err := os.OpenFile(root, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dir.Close() })
	source, err := local.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { source.Close() })

	for _, tc := range []struct {
		prefix string
		keys   []string
	}{
		{"a/", []string{"a/", "a/a", "a/inner/", "a/inner/z", "a/linked"}},
		{"empty/", []string{"empty/"}},
	} {
		t.Run(tc.prefix, func(t *testing.T) {
			capture := newCapture(t, tc.prefix, 1<<20)
			summary, err := source.Walk(ctx, listing.WalkRequest{Prefix: []byte(tc.prefix), Workers: 4}, capture.Add)
			if err != nil {
				t.Fatal(err)
			}
			out := filepath.Join(t.TempDir(), "patch")
			if err := capture.Write(ctx, out, summary); err != nil {
				t.Fatal(err)
			}

			d, err := reader.OpenDir(ctx, out, seekparquet.OpenOptions{})
			if err != nil {
				t.Fatal(err)
			}
			t.Cleanup(func() { d.Close() })
			if err := d.CheckSchema(ctx); err != nil {
				t.Fatal(err)
			}
			meta := d.Metadata()
			if meta.Scope == nil || meta.Scope.Prefix == nil || *meta.Scope.Prefix != tc.prefix ||
				meta.Coverage == nil || meta.Coverage.Complete == nil || !*meta.Coverage.Complete ||
				!sameTime(meta.Coverage.ListingStartedAt, summary.Evidence.Started) || !sameTime(meta.Coverage.ListingFinishedAt, summary.Evidence.Finished) {
				t.Fatalf("manifest: scope = %+v, coverage = %+v", meta.Scope, meta.Coverage)
			}
			inv, err := view.Open(d)
			if err != nil {
				t.Fatal(err)
			}
			var keys []string
			_, err = inv.Walk(ctx, listing.WalkRequest{Prefix: []byte(tc.prefix), Workers: 1}, func(batch listing.WalkBatch) error {
				for _, entry := range batch.Entries {
					keys = append(keys, string(entry.Key))
					live, err := source.Lookup(ctx, entry.Key)
					if err != nil {
						return err
					}
					if !reflect.DeepEqual(live.Entry, &entry) {
						t.Errorf("stored %q = %+v, live = %+v", entry.Key, entry, live.Entry)
					}
				}
				return nil
			})
			if err != nil {
				t.Fatal(err)
			}
			if !slices.Equal(keys, tc.keys) {
				t.Fatalf("stored keys = %q, want %q", keys, tc.keys)
			}
		})
	}
}

func sameTime(got, want *time.Time) bool {
	return got != nil && want != nil && got.UnixMicro() == want.UnixMicro()
}

func TestCaptureRejectsIncompleteWalk(t *testing.T) {
	ctx := context.Background()
	now := time.Now()
	complete := listing.WalkSummary{Complete: true, Entries: 1, Evidence: listing.Evidence{Started: &now, Finished: &now, Unlocated: new(int64)}}
	two := complete
	two.Entries = 2
	self := folderEntry("a/")
	for _, test := range []struct {
		name    string
		batch   listing.WalkBatch
		summary listing.WalkSummary
		budget  int64
		want    error
	}{
		{"unfinished", listing.WalkBatch{Entries: []listing.Entry{self}}, listing.WalkSummary{}, 1024, patch.ErrIncomplete},
		{"unread", listing.WalkBatch{Entries: []listing.Entry{self}, Unread: []listing.Unread{{Key: []byte("a/restricted/"), Reason: listing.ErrAuth}}}, complete, 1024, patch.ErrIncomplete},
		{"missing self", listing.WalkBatch{Entries: []listing.Entry{folderEntry("a/sub/")}}, complete, 1024, patch.ErrIncomplete},
		{"lexical sibling", listing.WalkBatch{Entries: []listing.Entry{self, folderEntry("a0/")}}, two, 1024, listing.ErrInvalidRequest},
		{"budget", listing.WalkBatch{Entries: []listing.Entry{self}}, complete, 129, patch.ErrBudget},
	} {
		t.Run(test.name, func(t *testing.T) {
			capture := newCapture(t, "a/", test.budget)
			_ = capture.Add(test.batch)
			out := filepath.Join(t.TempDir(), "patch")
			if err := capture.Write(ctx, out, test.summary); !errors.Is(err, test.want) {
				t.Fatalf("Write = %v, want %v", err, test.want)
			}
			if _, err := os.Stat(out); !errors.Is(err, os.ErrNotExist) {
				t.Fatalf("output exists or could not be checked: %v", err)
			}
		})
	}
}

func TestCaptureCancelAndCopy(t *testing.T) {
	capture := newCapture(t, "a/", 1024)
	self := folderEntry("a/")
	if err := capture.Add(listing.WalkBatch{Entries: []listing.Entry{self}}); err != nil {
		t.Fatal(err)
	}
	self.Key[0] = 'x'
	*self.AllocatedBytes = 9
	*self.Device = 12
	now := time.Now()
	summary := listing.WalkSummary{Complete: true, Entries: 1, Evidence: listing.Evidence{Started: &now, Finished: &now, Unlocated: new(int64)}}
	out := filepath.Join(t.TempDir(), "patch")
	ctx, cancel := context.WithCancel(context.Background())
	cancel()
	if err := capture.Write(ctx, out, summary); !errors.Is(err, context.Canceled) {
		t.Fatalf("Write = %v, want context cancellation", err)
	}
	ctx = context.Background()
	if err := capture.Write(ctx, out, summary); err != nil {
		t.Fatal(err)
	}
	inv, err := view.OpenDir(ctx, out)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { inv.Close() })
	got, err := inv.Lookup(ctx, []byte("a/"))
	if err != nil {
		t.Fatal(err)
	}
	if got.Entry == nil || got.Entry.AllocatedBytes == nil || *got.Entry.AllocatedBytes != 0 || got.Entry.Device == nil || *got.Entry.Device != 0 {
		t.Fatalf("stored entry = %+v, want the values before reuse", got.Entry)
	}
}

func newCapture(t *testing.T, prefix string, budget int64) *patch.Capture {
	t.Helper()
	capture, err := patch.New("local://fixture", prefix, budget)
	if err != nil {
		t.Fatal(err)
	}
	return capture
}

func folderEntry(key string) listing.Entry {
	return listing.Entry{
		Key: []byte(key), Kind: listing.KindDir, Size: new(int64), AllocatedBytes: new(int64),
		Device: new(uint64), Inode: new(uint64), Links: new(uint32), LastModified: new(time.Now()),
	}
}

func TestCapturedAncestorIsAnExactPartialListing(t *testing.T) {
	ctx := context.Background()
	capture := newCapture(t, "a/b/c/", 134)
	directory := folderEntry("a/b/")
	if err := capture.AddAncestor(directory); err != nil {
		t.Fatal(err)
	}
	*directory.Device = 12
	if err := capture.AddAncestor(folderEntry("a/")); !errors.Is(err, patch.ErrBudget) {
		t.Fatalf("second ancestor = %v, want shared capture budget exhausted", err)
	}

	now := time.Now()
	evidence := listing.Evidence{Started: &now, Finished: &now, Unlocated: new(int64)}
	out := filepath.Join(t.TempDir(), "ancestors")
	if err := capture.WriteAncestors(ctx, out, []string{"a/b/"}, evidence); err != nil {
		t.Fatal(err)
	}
	dataset, err := reader.OpenDir(ctx, out, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer dataset.Close()
	meta := dataset.Metadata()
	if meta.Coverage == nil || meta.Coverage.Complete == nil || *meta.Coverage.Complete {
		t.Fatalf("sparse directory listing claims the whole source: %+v", meta.Coverage)
	}
	inventory, err := view.Open(dataset)
	if err != nil {
		t.Fatal(err)
	}
	defer inventory.Close()
	got, err := inventory.Lookup(ctx, []byte("a/b/"))
	if err != nil || got.Entry == nil || got.Entry.Device == nil || *got.Entry.Device != 0 {
		t.Fatalf("directory row = %+v, %v, want its original device", got.Entry, err)
	}
}

func TestOnePatchIncludesCompleteFolderAndSelectedAncestors(t *testing.T) {
	ctx := context.Background()
	capture := newCapture(t, "a/b/", 4096)
	if err := capture.AddAncestor(folderEntry("a/")); err != nil {
		t.Fatal(err)
	}
	batch := listing.WalkBatch{Entries: []listing.Entry{folderEntry("a/b/"), folderEntry("a/b/empty/")}}
	if err := capture.Add(batch); err != nil {
		t.Fatal(err)
	}
	now := time.Now()
	summary := listing.WalkSummary{Complete: true, Entries: 2, Evidence: listing.Evidence{Started: &now, Finished: &now, Unlocated: new(int64)}}
	dir := filepath.Join(t.TempDir(), "patch")
	if err := capture.WriteWithAncestors(ctx, dir, summary, []string{"a/"}); err != nil {
		t.Fatal(err)
	}

	d, err := reader.OpenDir(ctx, dir, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	coverage := d.Metadata().Coverage
	if coverage == nil || coverage.Complete == nil || *coverage.Complete {
		t.Fatal("combined patch must describe a partial source listing")
	}
	inventory, err := view.Open(d)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	_, err = inventory.Walk(ctx, listing.WalkRequest{Workers: 1}, func(batch listing.WalkBatch) error {
		for _, entry := range batch.Entries {
			keys = append(keys, string(entry.Key))
		}
		return nil
	})
	if err != nil || !slices.Equal(keys, []string{"a/", "a/b/", "a/b/empty/"}) {
		t.Fatalf("combined rows = %q, %v", keys, err)
	}
}
