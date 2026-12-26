// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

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
)

func TestNativeVanishedTypes(t *testing.T) {
	for _, tc := range []struct {
		name    string
		typ     uint8
		dirs    int64
		resolve bool
	}{
		{"directory", unix.DT_DIR, 1, false},
		{"unknown", unix.DT_UNKNOWN, 1, false},
		{"unknown-resolved-regular", unix.DT_UNKNOWN, 0, true},
		{"regular", unix.DT_REG, 0, false},
		{"symlink", unix.DT_LNK, 0, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := t.TempDir()
			p, err := New(root, Options{Fields: Stat})
			if err != nil {
				t.Fatal(err)
			}
			// Hold a decoded parent entry until stat, with its original d_type.
			sc := scratch{names: []byte("gone"), ents: []entry{{nameLen: 4, typ: tc.typ}}}
			fd := rootFD(t, root)
			if tc.resolve {
				mk(t, root, "gone", false)
				if err := p.resolveUnknown(t.Context(), fd, &sc); err != nil {
					t.Fatal(err)
				}
				if sc.ents[0].typ != unix.DT_REG {
					t.Fatalf("unknown-type resolution did not engage: %+v", sc.ents[0])
				}
				if err := os.Remove(filepath.Join(root, "gone")); err != nil {
					t.Fatal(err)
				}
			}
			buildKeys("", &sc)
			var st Stats
			rows, err := p.statInto(context.Background(), fd, root, sc.names, sc.keys, sc.ents, &st)
			if err != nil || len(rows) != 0 || st.Vanished != 1 || st.VanishedDirs != tc.dirs || st.StatErrors != 0 || st.Errors() != 1 {
				t.Fatalf("vanished=%d, vanished_dirs=%d (want %d), stat_errors=%d, errors=%d; rows=%v err=%v", st.Vanished, st.VanishedDirs, tc.dirs, st.StatErrors, st.Errors(), rows, err)
			}
		})
	}
}

// endingContext is cancelled from its Err's call number left+1 on.
type endingContext struct {
	context.Context
	left int
}

func (c *endingContext) Err() error {
	if c.left == 0 {
		return context.Canceled
	}
	c.left--
	return nil
}

// TestResolveUnknownStops: typing the entries that came without a type stats
// none after the listing is cancelled.
func TestResolveUnknownStops(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "f", false)
	p, err := New(root, Options{Fields: Stat})
	if err != nil {
		t.Fatal(err)
	}
	sc := scratch{names: []byte("f"), ents: slices.Repeat([]entry{{nameLen: 1, typ: unix.DT_UNKNOWN}}, 5)}
	err = p.resolveUnknown(&endingContext{t.Context(), 2}, rootFD(t, root), &sc)
	statted := 0
	for _, e := range sc.ents {
		if e.typ != unix.DT_UNKNOWN {
			statted++
		}
	}
	if !errors.Is(err, context.Canceled) || statted != 2 {
		t.Fatalf("%v after %d of %d entries were statted, want a stop after the 2 before the cancellation", err, statted, len(sc.ents))
	}
}

// An entry of no type whose lstat fails is a place a names listing did
// not read, not a row of unknown kind: it may be a directory, and a row
// would let a walk under its parent report itself complete.
func TestNamesUnknownTypeStatFails(t *testing.T) {
	root := t.TempDir()
	p, err := New(root, Options{Fields: Names})
	if err != nil {
		t.Fatal(err)
	}
	var places []string
	p.unreadTo = func(key string, _ error) { places = append(places, key) }
	name := strings.Repeat("n", 300) // lstat refuses it: ENAMETOOLONG
	sc := scratch{names: []byte(name), ents: []entry{{nameLen: uint32(len(name)), typ: unix.DT_UNKNOWN}}}
	buildKeys("d/", &sc)
	var st Stats
	rows, err := p.statInto(context.Background(), rootFD(t, root), root, sc.names, sc.keys, sc.ents, &st)
	if err != nil || len(rows) != 0 || st.StatErrors != 1 || len(places) != 1 || places[0] != "d/"+name {
		t.Fatalf("rows=%v err=%v stat_errors=%d places=%q", rows, err, st.StatErrors, places)
	}
}

// An entry of no type that resolveUnknown could not type and a later lstat
// does is a row of its kind; a directory, keyed and sorted as a file, is a
// place whose subtree was not read, counted as changed.
func TestNamesUnknownTypeResolvedLate(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "d/x", false)
	mk(t, root, "f", false)
	p, err := New(root, Options{Fields: Names})
	if err != nil {
		t.Fatal(err)
	}
	var places []string
	p.unreadTo = func(key string, _ error) { places = append(places, key) }
	sc := scratch{names: []byte("df"), ents: []entry{{nameOff: 0, nameLen: 1, typ: unix.DT_UNKNOWN}, {nameOff: 1, nameLen: 1, typ: unix.DT_UNKNOWN}}}
	buildKeys("", &sc)
	var st Stats
	rows, err := p.statInto(context.Background(), rootFD(t, root), root, sc.names, sc.keys, sc.ents, &st)
	if err != nil || len(rows) != 1 || rows[0].Key != "f" || rows[0].Data.Kind != KindFile || st.Changed != 1 || len(places) != 1 || places[0] != "d" {
		t.Fatalf("rows=%v err=%v changed=%d places=%q; want f a file, d a place", rows, err, st.Changed, places)
	}
}
