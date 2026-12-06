// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"errors"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"sync"
	"testing"

	"golang.org/x/sys/windows"

	"github.com/varveio/swath/reader/listing"
)

// failingHandles makes the links tier's handle read (openHandle) of each
// path in fail return its error, and of each path in dirs find a
// directory, for the rest of the test.
func failingHandles(t *testing.T, fail map[string]error, dirs ...string) {
	t.Helper()
	openHandle = func(path string, ask handleAsk) (handleRead, error) {
		if err, ok := fail[path]; ok {
			return handleRead{}, err
		}
		if slices.Contains(dirs, path) {
			return handleRead{dir: true, links: 1}, nil
		}
		return readHandle(path, ask)
	}
	t.Cleanup(func() { openHandle = readHandle })
}

// unreads records what p reports unread, and the directories it reports
// to the run (Opened.Begin's unreadable).
type unreads struct {
	mu   sync.Mutex
	keys map[string]error
	dirs []string
}

func recordUnread(p *Provider) *unreads {
	u := &unreads{keys: map[string]error{}}
	p.unreadTo = func(key string, reason error) {
		u.mu.Lock()
		defer u.mu.Unlock()
		u.keys[key] = reason
	}
	p.unreadable = func(prefix string) {
		u.mu.Lock()
		defer u.mu.Unlock()
		u.dirs = append(u.dirs, prefix)
	}
	return u
}

// TestLinksTierLostShare: a handle read by path that fails as not found is
// a vanished entry only where the root is still the one listed
// (pathRootUnchanged), and never for an error that only matches
// fs.ErrNotExist (ERROR_BAD_NETPATH, a lost share): those entries are
// unreadable, a directory reported to the run, and the listing is
// incomplete.
func TestLinksTierLostShare(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "a/f", false)
	mk(t, root, "c", false)
	mk(t, root, "y", false)
	failingHandles(t, map[string]error{
		filepath.Join(root, "a"): windows.ERROR_BAD_NETPATH,
		filepath.Join(root, "c"): windows.ERROR_FILE_NOT_FOUND,
	})
	for _, rootChanged := range []bool{false, true} {
		p, err := New(root, Options{Fields: Links})
		if err != nil {
			t.Fatal(err)
		}
		if rootChanged {
			// Another directory stands where the root was.
			if p.rootInfo, err = os.Stat(t.TempDir()); err != nil {
				t.Fatal(err)
			}
		}
		u := recordUnread(p)
		rows, st := walk(t, p, 2, 1<<12)
		wantUnread := []string{"a/"}
		if rootChanged {
			wantUnread = []string{"a/", "c"}
		}
		if got := slices.Sorted(maps.Keys(u.keys)); !slices.Equal(got, wantUnread) || !slices.Equal(u.dirs, []string{"a/"}) {
			t.Errorf("root changed %v: unread %v, directories %v, want %v and a/", rootChanged, u.keys, u.dirs, wantUnread)
		}
		vanished := int64(1)
		if rootChanged {
			vanished = 0
		}
		if st.Vanished != vanished || st.StatErrors != int64(len(wantUnread)) || st.Handles.Failed["not_found"] != 1 || st.Handles.Failed["other"] != 1 {
			t.Errorf("root changed %v: vanished %d, stat errors %d, handle failures %v", rootChanged, st.Vanished, st.StatErrors, st.Handles.Failed)
		}
		if len(rows) != 1 || rows[0].Key != "y" {
			t.Errorf("root changed %v: rows %v, want y", rootChanged, rows)
		}
	}
}

// TestLinksTierFailedEntryFilters: a links-tier handle failure on the run's
// own output (Options.Skip: a file, or a directory by its key with a /)
// is skipped, as emit skips it, not unreadable; a key filter that
// excludes an entry as a file does not hide one whose handle found a
// directory there (errHandleChanged), whose subtree the filter selects.
func TestLinksTierFailedEntryFilters(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "out", true)
	mk(t, root, "o", false)
	mk(t, root, "x", false)
	mk(t, root, "y", false)
	failingHandles(t, map[string]error{
		filepath.Join(root, "out"): windows.ERROR_ACCESS_DENIED,
		filepath.Join(root, "o"):   windows.ERROR_ACCESS_DENIED,
	}, filepath.Join(root, "x"))
	p, err := New(root, Options{Fields: Links, Skip: map[string]bool{"out/": true, "o": true}})
	if err != nil {
		t.Fatal(err)
	}
	p.keyOut = func(key string) bool { return key == "x" } // excludes the file x, not x/ or below
	u := recordUnread(p)
	rows, st := walk(t, p, 2, 1<<12)
	if st.Skipped != 2 || st.FilteredStatErrors != 0 || st.Changed != 1 || st.Errors() != 1 {
		t.Errorf("skipped %d, filtered %d, changed %d, errors %d %q; want 2 skipped and x changed",
			st.Skipped, st.FilteredStatErrors, st.Changed, st.Errors(), st.Samples)
	}
	if len(u.keys) != 1 || !errors.Is(u.keys["x"], listing.ErrUnavailable) || !slices.Equal(u.dirs, []string{"x/"}) {
		t.Errorf("unread %v, directories %v, want x and x/", u.keys, u.dirs)
	}
	if len(rows) != 1 || rows[0].Key != "y" {
		t.Errorf("rows %v, want y", rows)
	}
}

// TestLinksTierFileRootFails: a file root whose links-tier handle read
// fails is reported unread under its key, as an entry is, unless a key
// filter excludes it.
func TestLinksTierFileRootFails(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "f", false)
	path := filepath.Join(root, "f")
	failingHandles(t, map[string]error{path: windows.ERROR_ACCESS_DENIED})
	for _, excluded := range []bool{false, true} {
		p, err := New(path, Options{Fields: Links})
		if err != nil {
			t.Fatal(err)
		}
		if excluded {
			p.keyOut = func(key string) bool { return key == "f" }
		}
		u := recordUnread(p)
		rows, st := walk(t, p, 1, 1<<12)
		if len(rows) != 0 {
			t.Errorf("excluded %v: rows %v", excluded, rows)
		}
		switch {
		case excluded:
			if st.Errors() != 0 || st.FilteredStatErrors != 1 || len(u.keys) != 0 {
				t.Errorf("excluded: errors %d, filtered %d, unread %v", st.Errors(), st.FilteredStatErrors, u.keys)
			}
		case st.StatErrors != 1 || len(u.keys) != 1 || !errors.Is(u.keys["f"], listing.ErrAuth):
			t.Errorf("stat errors %d, unread %v, want f (ErrAuth)", st.StatErrors, u.keys)
		}
	}
}

// TestHeldLinksStandardFails: a held root's links tier leaves out an entry
// whose handle opens but whose FileStandardInfo cannot be read, as a
// listing by path does, rather than list the enumeration's length and
// space on disk, which can be stale; its Lookup is unknown.
func TestHeldLinksStandardFails(t *testing.T) {
	path := t.TempDir()
	mk(t, path, "f", false)
	mk(t, path, "y", false)
	readHeldStandard = func(h windows.Handle) (handleRead, error) {
		if name, err := heldStoredName(h); err == nil && name == "f" {
			return handleRead{}, windows.ERROR_ACCESS_DENIED
		}
		return readHandleStandard(h)
	}
	t.Cleanup(func() { readHeldStandard = readHandleStandard })
	o, err := OpenDir(openWindowsTestRoot(t, path), "", Options{Fields: Links})
	if err != nil {
		t.Fatal(err)
	}
	u := recordUnread(o.p)
	rows, st := walk(t, o.p, 2, 64)
	if len(rows) != 1 || rows[0].Key != "y" || st.StatErrors != 1 || !errors.Is(u.keys["f"], listing.ErrAuth) {
		t.Errorf("rows %v, stat errors %d, unread %v; want y, and f unread (ErrAuth)", rows, st.StatErrors, u.keys)
	}
	r, err := o.Lookup(context.Background(), "f")
	if err != nil || r.State != listing.LookupUnknown || !errors.Is(r.Err, listing.ErrAuth) {
		t.Errorf("Lookup(f) = %+v, %v, want unknown (ErrAuth)", r, err)
	}
	if r, err := o.Lookup(context.Background(), "y"); err != nil || r.State != listing.LookupPresent || !r.Row.Data.Has(HasNlink) {
		t.Errorf("Lookup(y) = %+v, %v", r, err)
	}
}
