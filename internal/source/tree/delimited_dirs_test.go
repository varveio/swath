// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package tree

import (
	"context"
	"errors"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/reader/listing"
)

// dirLister lists a filesystem's paths, a directory's ending in '/', its
// child folders as rows of their own.
func dirLister(paths []string, size int) *memLister {
	return &memLister{keys: paths, size: size, edit: func(prefix string, _ int, p *FolderPage[int64]) {
		p.Objects = slices.DeleteFunc(p.Objects, func(r schema.Row[int64]) bool { return r.Key == prefix })
		for _, f := range p.Folders {
			p.Dirs = append(p.Dirs, schema.Row[int64]{Key: f})
		}
		p.Folders = nil
	}}
}

// TestDelimitedDirs: a directory's own row comes before its subtree and
// after the siblings that sort before its slash-ended key, however the
// pages cut; an empty directory has its row alone.
func TestDelimitedDirs(t *testing.T) {
	paths := []string{"a", "a-b", "a.b/", "a.b/x", "a/", "a/b/", "a/b/c", "a/d", "a0", "empty/", "é/", "é/f"}
	slices.Sort(paths)
	for _, size := range []int{1, 3, 100} {
		got, d, w, err := walkDelimited(t, dirLister(paths, size), DelimitedOptions[int64]{ExactPrefixes: true})
		if err != nil || !slices.Equal(got, paths) {
			t.Fatalf("page size %d: %v\n got %q\nwant %q", size, err, got, paths)
		}
		if st := w.Stats(); st.Dirs != 5 || st.Files != 7 || d.Staged() != 0 {
			t.Errorf("page size %d: stats %+v, staged %d", size, st, d.Staged())
		}
		if n := d.opt.Counters.Snapshot(); n.Value("tree.prefixes") != 5 || n.Value("tree.folders_completed") != 6 {
			t.Errorf("page size %d: %s", size, mustJSON(n))
		}
	}
	// Pruned, a directory is not read.
	l := dirLister(paths, 100)
	d := NewDelimited[int64](l, DelimitedOptions[int64]{ExactPrefixes: true})
	w := NewWalker(d.Root(), d, Options[int64]{})
	w.SetPruneDirectories(func(key string) bool { return key == "a/" })
	var items []any
	if err := w.Expand(t.Context(), w.Root(), &recorder[struct{}, struct{}, int64]{items: &items}); err != nil {
		t.Fatal(err)
	}
	for _, it := range items {
		if r, ok := it.(FolderRange); ok && r.Prefix == "a/" {
			t.Error("a pruned directory is still read")
		}
	}
}

// TestDelimitedDirsRestart: restarted after any key it emitted, a walk emits
// every later key once: no row of a directory on the key's path again, and
// everything below it that is left. An excluded directory stays unread.
func TestDelimitedDirsRestart(t *testing.T) {
	paths := []string{"a", "a-b", "a.b/", "a.b/x", "a/", "a/b/", "a/b/c", "a/d", "a0", "empty/", "é/", "é/f/", "é/f/g", "日"}
	slices.Sort(paths)
	for _, exact := range []bool{true, false} {
		for _, excluded := range []string{"", "a/"} {
			var want []string
			for _, p := range paths {
				if excluded == "" || p == excluded || !strings.HasPrefix(p, excluded) {
					want = append(want, p)
				}
			}
			for i, after := range want {
				l := dirLister(paths, 2)
				d := NewDelimited(l, DelimitedOptions[int64]{ExactPrefixes: exact})
				if err := d.Restart(after); err != nil {
					t.Fatal(err)
				}
				w := NewWalker(d.Root(), d, Options[int64]{})
				w.SetPruneDirectories(func(key string) bool { return key == excluded })
				if got := drain(t, w); !slices.Equal(got, want[i+1:]) || excluded != "" && slices.Contains(l.prefixes, excluded) {
					t.Errorf("exact %t, without %q, after %q: %q, want %q; listed %q", exact, excluded, after, got, want[i+1:], l.prefixes)
				}
			}
		}
	}
}

// TestDelimitedDirsRefused: a directory's row is held to what a child
// folder is, and its bytes to the folder's budget.
func TestDelimitedDirsRefused(t *testing.T) {
	for _, keys := range [][]string{{"b/"}, {"a/"}, {"a/b"}, {"a/b/c/"}, {"a/b/", "a/b/"}} {
		l := &memLister{keys: []string{"a/x"}, size: 9, edit: func(prefix string, _ int, p *FolderPage[int64]) {
			if prefix == "a/" {
				for _, k := range keys {
					p.Dirs = append(p.Dirs, schema.Row[int64]{Key: k})
				}
			}
		}}
		if got, _, _, err := walkDelimited(t, l, DelimitedOptions[int64]{ExactPrefixes: true}); !errors.Is(err, source.ErrProtocol) {
			t.Errorf("directories %q in a/: listed %q, %v", keys, got, err)
		}
	}
	long := dirLister([]string{strings.Repeat("d", 1000) + "/"}, 9)
	if _, _, _, err := walkDelimited(t, long, DelimitedOptions[int64]{ExactPrefixes: true, FolderBytes: 1000}); err == nil {
		t.Error("a directory's row past the folder's budget is listed")
	}
}

type unreadRecorder struct {
	*recorder[struct{}, struct{}, int64]
	unread []listing.Unread
}

func (r *unreadRecorder) Unread(u listing.Unread) { r.unread = append(r.unread, u) }

// TestDelimitedSkip: Skip leaves a folder out whole, what its earlier pages
// held included, and reports the ones that could not be read.
func TestDelimitedSkip(t *testing.T) {
	denied := errors.New("denied")
	for _, reason := range []error{denied, nil} {
		l := &memLister{keys: []string{"a/1", "a/2"}, size: 1}
		d := NewDelimited[int64](failSecond{l, denied}, DelimitedOptions[int64]{
			Skip: func(folder string, err error) (error, bool) { return reason, folder == "a/" && errors.Is(err, denied) }})
		w := NewWalker(d.Root(), d, Options[int64]{})
		var items []any
		e := &unreadRecorder{recorder: &recorder[struct{}, struct{}, int64]{items: &items}}
		if err := w.Expand(t.Context(), FolderRange{Prefix: "a/"}, e); err != nil || len(items) != 0 || d.Staged() != 0 {
			t.Fatalf("%v, emitted %v, staged %d", err, items, d.Staged())
		}
		if want := reason != nil; (len(e.unread) == 1) != want || want && (string(e.unread[0].Key) != "a/" || e.unread[0].Reason != denied) {
			t.Errorf("reason %v: unread %v", reason, e.unread)
		}
	}
}

// failSecond fails every page but a folder's first.
type failSecond struct {
	FolderLister[int64]
	err error
}

func (f failSecond) ListFolder(ctx context.Context, prefix, token string) (*FolderPage[int64], error) {
	if token != "" {
		return nil, f.err
	}
	return f.FolderLister.ListFolder(ctx, prefix, token)
}
