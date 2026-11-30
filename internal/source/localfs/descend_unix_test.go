// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package localfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/varveio/swath/reader/listing"
)

// descended walks prefix below root by WalkDescended, with hook run on
// each open of the descent, before it opens name and after (nil: none),
// and returns the directories above the prefix, the walk's keys and its
// error.
func descended(t *testing.T, root, prefix string, hook func(name string, opened bool)) ([]Restated, []string, listing.WalkSummary, error) {
	t.Helper()
	if hook != nil {
		openat := provenOpenat
		provenOpenat = func(dir int, name string, flags int, mode uint32) (int, error) {
			hook(name, false)
			fd, err := openat(dir, name, flags, mode)
			hook(name, true)
			return fd, err
		}
		defer func() { provenOpenat = openat }()
	}
	st, err := OpenLive(holdDir(t, root))
	if err != nil {
		t.Fatal(err)
	}
	l, err := st.(*Live).withRows(Options{Fields: Stat})
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	above, sum, err := l.WalkDescended(context.Background(), listing.WalkRequest{Prefix: []byte(prefix), Workers: 1}, func(b listing.WalkBatch) error {
		for _, e := range b.Entries {
			keys = append(keys, string(e.Key))
		}
		return nil
	}, nil)
	slices.Sort(keys)
	return above, keys, sum, err
}

func inode(t *testing.T, path string) int64 {
	t.Helper()
	var s unix.Stat_t
	if err := unix.Lstat(path, &s); err != nil {
		t.Fatal(err)
	}
	return int64(s.Ino) //nolint:unconvert // Ino's type differs by platform
}

// TestDescendedRestatesTheOpenedChain: each directory above the prefix
// is restated from the descriptor the descent opened, and the walk reads
// the prefix through that same chain: a directory above it moved away
// and replaced while the descent holds it (a hold on the open below it)
// leaves the moved one's row and its subdirectory, never the replacement's
// row beside the old children nor an absence.
func TestDescendedRestatesTheOpenedChain(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "a/b/x", false)
	moved := inode(t, filepath.Join(root, "a"))

	above, keys, sum, err := descended(t, root, "a/b/", func(name string, opened bool) {
		if name != "b" || opened {
			return
		}
		if err := os.Rename(filepath.Join(root, "a"), filepath.Join(root, "a-moved")); err != nil {
			t.Error(err)
		}
		if err := os.Mkdir(filepath.Join(root, "a"), 0o755); err != nil {
			t.Error(err)
		}
	})
	if err != nil || !sum.Complete {
		t.Fatalf("the walk: %+v, %v", sum, err)
	}
	if len(above) != 1 || above[0].Row.Key != "a/" || above[0].Row.Data.Inode != moved || above[0].Finished.Before(above[0].Started) {
		t.Fatalf("restated %+v, want a/ as the directory the descent opened (inode %d)", above, moved)
	}
	if !slices.Equal(keys, []string{"a/b/", "a/b/x"}) {
		t.Fatalf("walked %q, want the opened chain's a/b/", keys)
	}
}

// TestDescendedRefuses: only the prefix may be absent; a directory above
// it absent or not a directory, a prefix that is not a directory, a name
// opened as spelled otherwise (as a case-insensitive filesystem opens
// it), and a directory above replaced between its open and its check are
// not proven.
func TestDescendedRefuses(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "a/b/x", false)
	mk(t, root, "Notes/y", false)
	mk(t, root, "f", false)

	for _, tc := range []struct {
		prefix string
		want   error
	}{
		{"a/gone/", listing.ErrNotFound},
		{"gone/b/", ErrPathNotProven},
		{"f/b/", ErrPathNotProven},
		{"a/b/x/", listing.ErrNotDirectory},
	} {
		_, _, _, err := descended(t, root, tc.prefix, nil)
		if !errors.Is(err, tc.want) || tc.want == ErrPathNotProven && errors.Is(err, listing.ErrNotFound) {
			t.Errorf("%s: %v, want %v", tc.prefix, err, tc.want)
		}
	}

	// A case-insensitive filesystem opens "notes" as "Notes": the listing
	// check sees that the parent lists no "notes".
	openat := provenOpenat
	provenOpenat = func(dir int, name string, flags int, mode uint32) (int, error) {
		if name == "notes" {
			name = "Notes"
		}
		return openat(dir, name, flags, mode)
	}
	_, _, _, err := descended(t, root, "notes/", nil)
	if !errors.Is(err, ErrPathNotProven) {
		t.Errorf("notes/ opened as Notes/: %v, want ErrPathNotProven", err)
	}
	// Another directory spelled "notes" beside it: the name is listed, but
	// its entry's inode is not the opened directory's.
	mk(t, root, "notes", true)
	_, _, _, err = descended(t, root, "notes/", nil)
	if !errors.Is(err, ErrPathNotProven) {
		t.Errorf("notes/ opened as Notes/ beside another notes/: %v, want ErrPathNotProven", err)
	}
	provenOpenat = openat

	// a/ replaced right after the descent opened it, before its check.
	_, _, _, err = descended(t, root, "a/b/", func(name string, opened bool) {
		if name != "a" || !opened {
			return
		}
		if err := os.Rename(filepath.Join(root, "a"), filepath.Join(root, "a-old")); err != nil {
			t.Error(err)
		}
		if err := os.Mkdir(filepath.Join(root, "a"), 0o755); err != nil {
			t.Error(err)
		}
	})
	if !errors.Is(err, ErrPathNotProven) {
		t.Fatalf("a/ replaced after its open: %v, want ErrPathNotProven", err)
	}
}

// walkChanging walks prefix below root at opt, by WalkDescended when
// proven, else by walkRows (an ordinary walk), with change run once, when
// prefix's entries have been read and before any is statted. It fails
// the test if change never ran.
func walkChanging(t *testing.T, root, prefix string, opt Options, proven bool, change func()) ([]string, listing.WalkSummary) {
	t.Helper()
	ran := false
	entriesRead = func(p string) {
		if p == prefix && !ran {
			ran = true
			change()
		}
	}
	defer func() { entriesRead = nil }()

	st, err := OpenLive(holdDir(t, root))
	if err != nil {
		t.Fatal(err)
	}
	l, err := st.(*Live).withRows(opt)
	if err != nil {
		t.Fatal(err)
	}
	var keys []string
	emit := func(b listing.WalkBatch) error {
		for _, e := range b.Entries {
			keys = append(keys, string(e.Key))
		}
		return nil
	}
	req := listing.WalkRequest{Prefix: []byte(prefix), Workers: 1}
	var sum listing.WalkSummary
	if proven {
		_, sum, err = l.WalkDescended(context.Background(), req, emit, nil)
	} else {
		sum, err = l.walkRows(context.Background(), req, emit, nil)
	}
	if err != nil {
		t.Fatal(err)
	}
	if !ran {
		t.Fatalf("%s was never read", prefix)
	}
	slices.Sort(keys)
	return keys, sum
}

// engines are the walk's engines this platform runs: the native one
// where there is one, and the portable one.
func engines() map[string]Options {
	out := map[string]Options{"portable": {Fields: Stat, Portable: true}}
	if nativeEngine {
		out["native"] = Options{Fields: Stat}
	}
	return out
}

// TestDescendedRenameIsUnread: a directory renamed within the walked
// directory after its read and before its stat leaves a refresh's walk
// incomplete, its subtree not known to have left; an ordinary walk counts
// it as vanished and stays complete, as it always has.
func TestDescendedRenameIsUnread(t *testing.T) {
	for name, opt := range engines() {
		for _, proven := range []bool{true, false} {
			root := t.TempDir()
			mk(t, root, "f/old/x", false)
			keys, sum := walkChanging(t, root, "f/", opt, proven, func() {
				if err := os.Rename(filepath.Join(root, "f", "old"), filepath.Join(root, "f", "new")); err != nil {
					t.Error(err)
				}
			})
			if !slices.Equal(keys, []string{"f/"}) {
				t.Errorf("%s, proven %v: walked %q, want f/ alone", name, proven, keys)
			}
			if proven && (sum.Complete || sum.Unread != 1) {
				t.Errorf("%s: a refresh's walk with old/ renamed: %+v, want incomplete with one unread", name, sum)
			}
			if !proven && (!sum.Complete || sum.Unread != 0) {
				t.Errorf("%s: an ordinary walk with old/ renamed: %+v, want complete", name, sum)
			}
		}
	}
}

// TestDescendedSwapIsUnread: a directory put at a subdirectory's name
// after the walked directory's read and before the stat, as a
// case-insensitive filesystem lets a "docs/" moved in answer for the
// "Docs/" the read listed, is not entered in a refresh's walk: the read
// listed another inode at the name, so the walk is incomplete. An
// ordinary walk enters it, as it always has.
func TestDescendedSwapIsUnread(t *testing.T) {
	for name, opt := range engines() {
		for _, proven := range []bool{true, false} {
			root := t.TempDir()
			mk(t, root, "f/Docs/old", false)
			mk(t, root, "staged/new", false)
			keys, sum := walkChanging(t, root, "f/", opt, proven, func() {
				if err := os.Rename(filepath.Join(root, "f", "Docs"), filepath.Join(root, "away")); err != nil {
					t.Error(err)
				}
				if err := os.Rename(filepath.Join(root, "staged"), filepath.Join(root, "f", "Docs")); err != nil {
					t.Error(err)
				}
			})
			if proven {
				if !slices.Equal(keys, []string{"f/"}) || sum.Complete || sum.Unread != 1 {
					t.Errorf("%s: a refresh's walk with Docs/ swapped: %q, %+v, want f/ alone, incomplete with one unread", name, keys, sum)
				}
				continue
			}
			if !slices.Equal(keys, []string{"f/", "f/Docs/", "f/Docs/new"}) || !sum.Complete {
				t.Errorf("%s: an ordinary walk with Docs/ swapped: %q, %+v, want the staged directory, complete", name, keys, sum)
			}
		}
	}
}
