// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package localfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"testing"

	"github.com/varveio/swath/reader/listing"
)

// An explicitly selected prefix has not been read from its parent. Its
// absence must still be reported unread, including for held roots.
func TestMissingHeldPrefixStillUnread(t *testing.T) {
	for _, portable := range []bool{false, true} {
		o, err := OpenDir(holdDir(t, t.TempDir()), "missing/", Options{Fields: Stat, Portable: portable})
		if err != nil {
			t.Fatal(err)
		}
		var unread int
		o.p.unreadTo = func(key string, reason error) {
			unread++
			if key != "missing/" || !errors.Is(reason, listing.ErrUnavailable) || !errors.Is(reason, os.ErrNotExist) {
				t.Errorf("unread %q: %v", key, reason)
			}
		}
		if err := o.p.Expand(context.Background(), o.p.Root(), &heldChildren{}); err != nil {
			t.Fatal(err)
		}
		st, c := o.p.Stats(), o.Report().Coverage
		if unread != 1 || st.OpenErrors != 1 || st.Vanished != 0 || st.VanishedDirs != 0 || c.Complete || c.Unreadable != 1 {
			t.Fatalf("portable=%v: unread=%d stats=%+v coverage=%+v", portable, unread, st, c)
		}
	}
}

func TestEntryVanishedBeforeStat(t *testing.T) {
	for _, tc := range []struct {
		name     string
		dir      bool
		wantDirs int64
	}{
		{"directory", true, 1},
		// The portable DirEntry type 0 cannot distinguish regular from unknown.
		{"regular-or-unknown", false, 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			mk(t, root, "gone", tc.dir)
			o, err := Open(root, Options{Fields: Stat, Portable: true}, nil)
			if err != nil {
				t.Fatal(err)
			}
			p := o.p
			var st Stats
			r := p.Root()
			d, ok, err := p.openPortable(context.Background(), r, &st)
			if err != nil || !ok {
				t.Fatalf("open root: %v", err)
			}
			defer d.release()
			ents, err := readDir(d.f)
			if err != nil || len(ents) != 1 {
				t.Fatalf("parent read: %v, %v", ents, err)
			}
			if err := os.Remove(filepath.Join(root, "gone")); err != nil {
				t.Fatal(err)
			}
			rows, err := p.portableRows(context.Background(), r, d.f, ents, &st)
			if err != nil || len(rows) != 0 || st.Vanished != 1 || st.VanishedDirs != tc.wantDirs || st.StatErrors != 0 || len(st.Samples) != 0 {
				t.Fatalf("vanished=%d, vanished_dirs=%d (want %d), stat_errors=%d, samples=%q; rows=%v err=%v", st.Vanished, st.VanishedDirs, tc.wantDirs, st.StatErrors, st.Samples, rows, err)
			}
			p.stats.add(&st)
			if c := o.Report().Coverage; !c.Complete || c.Unreadable != 0 || *c.VanishedDirs != tc.wantDirs {
				t.Fatalf("stat vanish coverage %+v", c)
			}
		})
	}
}
