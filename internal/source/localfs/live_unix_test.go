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
	"strings"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/reader/listing"
)

// TestLiveOtherDevice: a directory on another device than the held root,
// which a test cannot mount, made so by the device check's stat: it is
// listed as a child directory of its parent; its own level, and one below
// it, fail as on another device; a lookup through it is unknown, in that
// class; the directory itself is present.
func TestLiveOtherDevice(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "m/x/f", false)
	mk(t, root, "f", false)
	var m unix.Stat_t
	if err := unix.Stat(filepath.Join(root, "m"), &m); err != nil {
		t.Fatal(err)
	}
	fstat := lookupFstat
	t.Cleanup(func() { lookupFstat = fstat })
	lookupFstat = func(fd int, s *unix.Stat_t) error {
		err := fstat(fd, s)
		if err == nil && s.Ino == m.Ino {
			s.Dev++
		}
		return err
	}
	st, err := OpenLive(holdDir(t, root))
	if err != nil {
		t.Fatal(err)
	}
	ctx := context.Background()

	lvl, err := st.List(ctx, nil, "", 10)
	if err != nil || len(lvl.Objects) != 2 || string(lvl.Objects[1].Key) != "m/" || lvl.Objects[1].Kind != listing.KindDir {
		t.Fatalf("the root: %+v %v", lvl, err)
	}
	for _, prefix := range []string{"m/", "m/x/"} {
		if _, err := st.List(ctx, []byte(prefix), "", 10); !errors.Is(err, listing.ErrOtherDevice) {
			t.Errorf("%s: %v, want ErrOtherDevice", prefix, err)
		}
	}
	r, err := st.Lookup(ctx, []byte("m/x/f"))
	if err != nil || r.State != listing.LookupUnknown || !errors.Is(r.Reason, listing.ErrOtherDevice) ||
		!strings.Contains(r.Reason.Error(), errOtherDevice.Error()) {
		t.Errorf("m/x/f: %+v %v, want unknown on another device", r, err)
	}
	if r, err := st.Lookup(ctx, []byte("m")); err != nil || r.State != listing.LookupPresent || string(r.Entry.Key) != "m/" {
		t.Errorf("m: %+v %v", r, err)
	}
}

// TestLiveLevelSelf: a level's first page of a prefix begins with the
// directory's own entry, beside its children: a page of one holds it and
// one child.
func TestLiveLevelSelf(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "d/a", false)
	mk(t, root, "d/b/c", false)
	st, err := OpenLive(holdDir(t, root))
	if err != nil {
		t.Fatal(err)
	}
	var levels []*live.Level
	token := ""
	for {
		lvl, err := st.List(context.Background(), []byte("d/"), token, 1)
		if err != nil {
			t.Fatal(err)
		}
		levels = append(levels, lvl)
		if !lvl.Truncated {
			break
		}
		token = lvl.Next
	}
	if len(levels) != 2 || len(levels[0].Objects) != 2 || string(levels[0].Objects[0].Key) != "d/" || levels[0].Objects[0].Kind != listing.KindDir ||
		string(levels[0].Objects[1].Key) != "d/a" || levels[0].Next != "d/a" || string(levels[1].Objects[0].Key) != "d/b/" {
		t.Errorf("levels %+v", levels)
	}
	if _, err := st.List(context.Background(), []byte("d/"), "e/a", 1); !errors.Is(err, listing.ErrInvalidToken) {
		t.Errorf("a token outside the prefix: %v", err)
	}
	f, err := os.Open(filepath.Join(root, "d/a"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	if _, err := OpenLive(f); !errors.Is(err, listing.ErrNotDirectory) {
		t.Errorf("a file root: %v", err)
	}
}

// TestLiveWalkUnsearchable: a walk of a directory the caller may read but
// not search, here an empty one, lists it: its own row is a stat of its
// descriptor and its entries are read through that descriptor, neither
// through "." in it, which would need search permission.
func TestLiveWalkUnsearchable(t *testing.T) {
	if os.Geteuid() == 0 {
		t.Skip("root searches any directory")
	}
	root := t.TempDir()
	mk(t, root, "d", true)
	if err := os.Chmod(filepath.Join(root, "d"), 0o444); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(filepath.Join(root, "d"), 0o755)
	st, err := OpenLive(holdDir(t, root))
	if err != nil {
		t.Fatal(err)
	}

	var keys []string
	res, err := live.NewSource(st, true).Walk(context.Background(), listing.WalkRequest{Prefix: []byte("d/")}, func(b listing.WalkBatch) error {
		for _, e := range b.Entries {
			keys = append(keys, string(e.Key))
		}
		return nil
	})
	if err != nil || !res.Complete || !slices.Equal(keys, []string{"d/"}) {
		t.Fatalf("walk of a readable, unsearchable directory: %q, %+v, %v", keys, res, err)
	}
}

// TestWalkRefusesReplacedDirectory: in a proven walk (WalkDescended) a
// directory moved away after its parent's listing statted it, and another
// put at its name, is not listed under the first one's row: the walk
// leaves it unread and is incomplete. An ordinary walk makes no such
// check, as before: it lists the replacement's entries. One worker hands
// a directory's rows, which hold the hook, before it opens any
// subdirectory.
func TestWalkRefusesReplacedDirectory(t *testing.T) {
	for _, proven := range []bool{true, false} {
		root := t.TempDir()
		mk(t, root, "a/b/old", false)
		mk(t, root, "other/new", false)
		st, err := OpenLive(holdDir(t, root))
		if err != nil {
			t.Fatal(err)
		}
		l, err := st.(*Live).withRows(Options{Fields: Stat})
		if err != nil {
			t.Fatal(err)
		}

		swapped := false
		var keys []string
		emit := func(b listing.WalkBatch) error {
			for _, e := range b.Entries {
				keys = append(keys, string(e.Key))
			}
			return nil
		}
		rows := func(rows []Row) {
			for _, r := range rows {
				if r.Key == "a/b/" && !swapped {
					swapped = true
					if err := os.Rename(filepath.Join(root, "a/b"), filepath.Join(root, "b-moved")); err != nil {
						t.Error(err)
					}
					if err := os.Rename(filepath.Join(root, "other"), filepath.Join(root, "a/b")); err != nil {
						t.Error(err)
					}
				}
			}
		}
		req := listing.WalkRequest{Prefix: []byte("a/"), Workers: 1}
		var res listing.WalkSummary
		if proven {
			_, res, err = l.WalkDescended(context.Background(), req, emit, rows)
		} else {
			res, err = l.walkRows(context.Background(), req, emit, rows)
		}
		if !swapped {
			t.Fatal("the walk never handed the row of a/b/")
		}
		switch {
		case proven && (err != nil || res.Complete || res.Unread == 0 || slices.Contains(keys, "a/b/new")):
			t.Errorf("a proven walk, a directory replaced after its row: %q, %+v, %v; want it unread and the walk incomplete", keys, res, err)
		case !proven && (err != nil || !res.Complete || !slices.Contains(keys, "a/b/new")):
			t.Errorf("an ordinary walk: %q, %+v, %v; want it complete, as before", keys, res, err)
		}
	}
}

// TestSameDirNeedsIdentity: a directory whose parent's stat gave no
// device and inode cannot be checked, which a proven walk refuses.
func TestSameDirNeedsIdentity(t *testing.T) {
	fd, err := unix.Open(t.TempDir(), unix.O_RDONLY|unix.O_DIRECTORY, 0)
	if err != nil {
		t.Fatal(err)
	}
	if err := sameDir(fd, Range{}); !errors.Is(err, errNoIdentity) {
		t.Fatalf("sameDir without an identity: %v, want errNoIdentity", err)
	}
}

// walkRows is an ordinary walk of req.Prefix, not proven, whose rows are
// also handed to rows, as WalkDescended hands them.
func (l *Live) walkRows(ctx context.Context, req listing.WalkRequest, emit func(listing.WalkBatch) error, rows func([]Row)) (listing.WalkSummary, error) {
	return live.NewSource(l, true).WalkBy(ctx, req, emit, func(ctx context.Context, w live.Walk, sink live.Sink) error {
		return l.walk(ctx, w, sink, rows, nil)
	})
}
