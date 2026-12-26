// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package inventory

import (
	"encoding/binary"
	"errors"
	"fmt"
	"os"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// TestUnreadPlacesCoverage: a listing records the places it handed on in
// key order, each once, when they lie in its scope and locate each entry
// it counts as unreadable, directories on another device recorded and not
// counted; otherwise it records that there were places it does not keep,
// and nothing when it handed on none. Past the bound of places or bytes it
// records their count alone.
func TestUnreadPlacesCoverage(t *testing.T) {
	denied := func(k string) listing.Unread {
		return listing.Unread{Key: []byte(k), Reason: fmt.Errorf("%w: EACCES", listing.ErrAuth)}
	}
	mount := func(k string) listing.Unread {
		return listing.Unread{Key: []byte(k), Reason: fmt.Errorf("%w: mount", listing.ErrOtherDevice)}
	}
	for _, tc := range []struct {
		name       string
		unread     []listing.Unread
		unreadable int64
		prefix     string
		want       string
	}{
		{"none", nil, 0, "", ""},
		{"none, a count of a source without places", nil, 3, "", ""},
		{"located, out of order and twice", []listing.Unread{denied("b/"), denied("a/"), denied("b/")}, 2, "", "a/ permission_denied, b/ permission_denied"},
		{"a mount and a place", []listing.Unread{mount("m/"), denied("a/")}, 1, "", "a/ permission_denied, m/ other_device"},
		{"a mount alone", []listing.Unread{mount("m/")}, 0, "", "m/ other_device"},
		{"a mount for an unreadable entry", []listing.Unread{mount("m/")}, 1, "", "truncated"},
		{"fewer places than unreadable", []listing.Unread{denied("a/")}, 2, "", "truncated"},
		{"outside the scope", []listing.Unread{denied("q/a/")}, 1, "p/", "truncated"},
		{"in the scope", []listing.Unread{denied("p/a/")}, 1, "p/", "p/a/ permission_denied"},
		{"the root's own read failed", []listing.Unread{denied(""), denied("a/")}, 2, "", "truncated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var p unreadPlaces
			for _, u := range tc.unread {
				p.add(u)
			}
			list, truncated := p.coverage(tc.unreadable, tc.prefix)
			if got := describePlaces(list, truncated); got != tc.want {
				t.Fatalf("recorded %q, want %q", got, tc.want)
			}
		})
	}
}

// TestUnreadPlacesBound: past maxListingUnread places, or
// maxListingUnreadBytes of them, a listing keeps none, however many its
// workers hand on at once, and records their count alone.
func TestUnreadPlacesBound(t *testing.T) {
	defer func(n, b int) { maxListingUnread, maxListingUnreadBytes = n, b }(maxListingUnread, maxListingUnreadBytes)
	for _, tc := range []struct {
		name         string
		places, size int
		n            int
		want         string
	}{
		{"at the bound", 4, 1 << 20, 4, "4 places"},
		{"past the count", 4, 1 << 20, 5, "truncated"},
		{"past the bytes", 1000, 200, 5, "truncated"},
		{"a great many", 4, 1 << 20, 10000, "truncated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			maxListingUnread, maxListingUnreadBytes = tc.places, tc.size
			var p unreadPlaces
			var wg sync.WaitGroup
			for w := range 4 {
				wg.Go(func() {
					for i := w; i < tc.n; i += 4 {
						p.add(listing.Unread{Key: fmt.Appendf(nil, "d%05d/", i), Reason: listing.ErrAuth})
					}
				})
			}
			wg.Wait()
			if len(p.list) > tc.places {
				t.Fatalf("%d places kept, past the bound of %d", len(p.list), tc.places)
			}
			list, truncated := p.coverage(int64(tc.n), "")
			got := describePlaces(list, truncated)
			if !truncated {
				got = fmt.Sprintf("%d places", len(list))
			}
			if got != tc.want {
				t.Fatalf("%d places: recorded %s, want %s", tc.n, got, tc.want)
			}
		})
	}
}

// TestUnreadPlacesJournaled: a part's record takes the places before its
// last key that no record has, the final part's every other one, and those
// past the bounds as a count. A resumed run's coverage has them, and is
// not complete.
func TestUnreadPlacesJournaled(t *testing.T) {
	defer func(n int) { maxListingUnread = n }(maxListingUnread)
	denied := func(k string) listing.Unread { return listing.Unread{Key: []byte(k), Reason: listing.ErrAuth} }
	for _, tc := range []struct {
		name    string
		bound   int
		last    []string // each part's last key
		final   bool
		records string // each part's places, and how many more
		before  int64
		list    string
	}{
		{"before the last key alone", 9, []string{"b/", "d"}, false, "a/ 0|b/ c/ 0", 3, "a/ permission_denied, b/ permission_denied, c/ permission_denied"},
		{"the final part", 9, []string{"b/", "d"}, true, "a/ 0|b/ c/ z/ 0", 4, "a/ permission_denied, b/ permission_denied, c/ permission_denied, z/ permission_denied"},
		{"no part", 9, nil, false, "", 0, ""},
		{"past the bound", 2, []string{"b/", "d"}, false, "2|b/ 0", 3, "truncated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			maxListingUnread = tc.bound
			var p unreadPlaces
			for _, k := range []string{"z/", "b/", "a/", "c/"} { // as workers meet them
				p.add(denied(k))
			}
			var recs []journal.Record
			var got []string
			for i, last := range tc.last {
				unread, more := p.record(last, tc.final && i == len(tc.last)-1)
				recs = append(recs, journal.Record{Unread: unread, UnreadMore: more})
				var keys []string
				for _, u := range unread {
					keys = append(keys, string(u.Key))
				}
				slices.Sort(keys)
				got = append(got, strings.Join(append(keys, fmt.Sprint(more)), " "))
			}
			if s := strings.Join(got, "|"); s != tc.records {
				t.Errorf("records %q, want %q", s, tc.records)
			}
			var r unreadPlaces
			r.resume(recs)
			cov := source.Coverage{Complete: true}
			r.earlier(&cov)
			list, truncated := r.coverage(cov.Unreadable, "")
			if s := describePlaces(list, truncated); s != tc.list || cov.Unreadable != tc.before || cov.Complete != (tc.before == 0) {
				t.Errorf("resumed: %q, %+v; want %q, %d unreadable", s, cov, tc.list, tc.before)
			}
		})
	}
}

// TestUnreadRecordBound: a part's record takes the places it has room for
// and counts the others, so that the journal still tells a record whose
// length was damaged from an append that never completed.
func TestUnreadRecordBound(t *testing.T) {
	var p unreadPlaces
	const n = 800
	for i := range n {
		p.add(listing.Unread{Key: fmt.Appendf(nil, "%059d/", i), Reason: listing.ErrAuth})
	}
	unread, more := p.record("1", false)
	if len(unread) == 0 || int64(len(unread))+more != n {
		t.Fatalf("%d places and %d more, want %d", len(unread), more, n)
	}
	if list, truncated := p.coverage(n, ""); len(list) != n || truncated {
		t.Errorf("the run's own coverage has %d places, truncated %t", len(list), truncated)
	}
	out := t.TempDir()
	j, err := journal.Create(out, journal.Identity{Tool: "swath"}, nil)
	if err != nil {
		t.Fatal(err)
	}
	before, err := os.Stat(journal.Path(out))
	if err != nil {
		t.Fatal(err)
	}
	if err := j.Append(journal.Record{Part: dataset.PartInfo{Rows: 1, MinKey: "0", MaxKey: "1"}, RowsTotal: 1, Unread: unread, UnreadMore: more}); err != nil {
		t.Fatal(err)
	}
	j.Close()
	b, err := os.ReadFile(journal.Path(out))
	if err != nil {
		t.Fatal(err)
	}
	size := b[before.Size():][:4]
	binary.LittleEndian.PutUint32(size, binary.LittleEndian.Uint32(size)+7)
	if err := os.WriteFile(journal.Path(out), b, 0o644); err != nil {
		t.Fatal(err)
	}
	if st, err := journal.Read(out); !errors.Is(err, journal.ErrCorrupt) {
		t.Errorf("a record of %d bytes, its length damaged: %+v, %v", int64(len(b))-before.Size(), st, err)
	}
}

func describePlaces(list []reader.Unread, truncated bool) string {
	if truncated {
		return "truncated"
	}
	var out []string
	for _, u := range list {
		out = append(out, string(u.Key)+" "+string(u.Reason))
	}
	return strings.Join(out, ", ")
}
