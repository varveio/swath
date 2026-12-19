// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"testing"
	"time"
)

// TestRefreshedRangeCheck: Check refuses, on its own, each refreshed range
// ParseMetadata refuses in a manifest, for a local listing's keys, and
// takes a range that records its places as a reader does.
func TestRefreshedRangeCheck(t *testing.T) {
	at := time.Date(2026, 11, 1, 0, 0, 0, 0, time.UTC)
	place := func(key string) Unread { return Unread{Key: []byte(key), Reason: UnreadIOError} }
	count := func(n int64) *int64 { return &n }
	for _, tc := range []struct {
		name string
		edit func(*RefreshedRange)
		ok   bool
	}{
		{"places in its range", func(*RefreshedRange) {}, true},
		{"its places counted", func(r *RefreshedRange) { r.Unread, r.UnreadTruncated, r.Unreadable = nil, true, count(2) }, true},
		{"no start key", func(r *RefreshedRange) { r.StartKey = nil }, false},
		{"no end key", func(r *RefreshedRange) { r.EndKey = nil }, false},
		{"no time", func(r *RefreshedRange) { r.ListingFinishedAt = time.Time{} }, false},
		{"empty", func(r *RefreshedRange) { r.EndKey = r.StartKey }, false},
		{"finished before it started", func(r *RefreshedRange) { r.ListingStartedAt = at.Add(time.Hour) }, false},
		{"a place without a key", func(r *RefreshedRange) { r.Unread[0].Key = nil }, false},
		{"a place without a reason", func(r *RefreshedRange) { r.Unread[0].Reason = "" }, false},
		{"places out of key order", func(r *RefreshedRange) { r.Unread[0], r.Unread[1] = r.Unread[1], r.Unread[0] }, false},
		{"a place twice", func(r *RefreshedRange) { r.Unread[1] = r.Unread[0] }, false},
		{"a place outside its range", func(r *RefreshedRange) { r.Unread[1] = place("zz") }, false},
		{"places beside unread_truncated", func(r *RefreshedRange) { r.UnreadTruncated = true }, false},
		{"a count without unread_truncated", func(r *RefreshedRange) { r.Unread, r.Unreadable = nil, count(0) }, false},
		{"a negative count", func(r *RefreshedRange) { r.Unread, r.UnreadTruncated, r.Unreadable = nil, true, count(-1) }, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			r := RefreshedRange{StartKey: []byte("f/"), EndKey: []byte("f0"), ListingStartedAt: at, ListingFinishedAt: at,
				Unread: []Unread{place("f/sub/"), place("f/x")}}
			tc.edit(&r)
			if err := r.Check(true); (err == nil) != tc.ok {
				t.Fatalf("Check: %v, want ok %v", err, tc.ok)
			}
		})
	}
}
