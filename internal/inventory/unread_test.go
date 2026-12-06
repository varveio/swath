// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package inventory

import (
	"fmt"
	"strings"
	"sync"
	"testing"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// TestUnreadPlacesCoverage: a listing records the places it handed on in
// key order, each once, when they lie in its scope and locate each entry
// it counts as unreadable, directories on another device recorded and not
// counted; otherwise it records that there were places it does not keep,
// and nothing when it handed on none. Past the bound of places or bytes,
// and on a resumed listing, it records their count alone.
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
		resumed    bool
		want       string
	}{
		{"none", nil, 0, "", false, ""},
		{"none, a count of a source without places", nil, 3, "", false, ""},
		{"located, out of order and twice", []listing.Unread{denied("b/"), denied("a/"), denied("b/")}, 2, "", false, "a/ permission_denied, b/ permission_denied"},
		{"a mount and a place", []listing.Unread{mount("m/"), denied("a/")}, 1, "", false, "a/ permission_denied, m/ other_device"},
		{"a mount alone", []listing.Unread{mount("m/")}, 0, "", false, "m/ other_device"},
		{"a mount for an unreadable entry", []listing.Unread{mount("m/")}, 1, "", false, "truncated"},
		{"fewer places than unreadable", []listing.Unread{denied("a/")}, 2, "", false, "truncated"},
		{"outside the scope", []listing.Unread{denied("q/a/")}, 1, "p/", false, "truncated"},
		{"in the scope", []listing.Unread{denied("p/a/")}, 1, "p/", false, "p/a/ permission_denied"},
		{"the root's own read failed", []listing.Unread{denied(""), denied("a/")}, 2, "", false, "truncated"},
		{"resumed", []listing.Unread{denied("a/")}, 1, "", true, "truncated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var p unreadPlaces
			for _, u := range tc.unread {
				p.add(u)
			}
			list, truncated := p.coverage(tc.unreadable, tc.prefix, tc.resumed)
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
			list, truncated := p.coverage(int64(tc.n), "", false)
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
