// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"errors"
	"testing"

	"golang.org/x/sys/unix"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/reader/listing"
)

// TestLookupSpellingRule: where a name resolves that its directory stores
// under another spelling, as a case-folding filesystem resolves it (made
// so here by the stored-name check, since this filesystem resolves bytes),
// a lookup is absent, at the key and at a directory on the way, and a
// level or a walk of such a directory, or through one, is not found;
// where the stored name cannot be read the key is unknown, in the read's
// class, never present, and a level or a walk fails in that class; every
// other key answers as before.
func TestLookupSpellingRule(t *testing.T) {
	root := t.TempDir()
	mk(t, root, "alias/alias", false)
	mk(t, root, "alias/kept", false)
	mk(t, root, "locked/kept", false)
	mk(t, root, "kept/kept", false)
	o, err := OpenDir(holdDir(t, root), "", Options{Fields: Stat})
	if err != nil {
		t.Fatal(err)
	}
	st, err := OpenLive(holdDir(t, root))
	if err != nil {
		t.Fatal(err)
	}

	saved := storesName
	defer func() { storesName = saved }()
	storesName = func(_ context.Context, _ int, name string) (bool, error) {
		switch name {
		case "alias":
			return false, nil
		case "locked":
			return false, unix.EACCES
		}
		return true, nil
	}

	ctx := context.Background()
	for key, want := range map[string]listing.LookupState{
		"kept": listing.LookupPresent, "kept/kept": listing.LookupPresent, "kept/": listing.LookupPresent,
		"alias": listing.LookupAbsent, "alias/": listing.LookupAbsent, "alias/kept": listing.LookupAbsent, "kept/alias": listing.LookupAbsent,
		"locked": listing.LookupUnknown, "locked/kept": listing.LookupUnknown,
	} {
		r, err := o.Lookup(ctx, key)
		if err != nil || r.State != want {
			t.Errorf("Lookup(%q) = %v, %v, %v; want %v", key, r.State, r.Err, err, want)
		}
		if want == listing.LookupUnknown && !errors.Is(r.Err, listing.ErrAuth) {
			t.Errorf("Lookup(%q): reason %v, want the class of the read that failed", key, r.Err)
		}
	}
	// A level and a walk answer a prefix as a lookup answers its key.
	src := live.NewSource(st, true)
	none := func(listing.WalkBatch) error { return nil }
	for prefix, want := range map[string]error{"alias/": listing.ErrNotFound, "alias/kept/": listing.ErrNotFound, "kept/alias/": listing.ErrNotFound, "locked/": listing.ErrAuth, "kept/": nil} {
		if _, err := st.List(ctx, []byte(prefix), "", 10); !errors.Is(err, want) {
			t.Errorf("a level of %q: %v, want %v", prefix, err, want)
		}
		if _, err := src.Walk(ctx, listing.WalkRequest{Prefix: []byte(prefix)}, none); !errors.Is(err, want) {
			t.Errorf("a walk of %q: %v, want %v", prefix, err, want)
		}
	}
}
