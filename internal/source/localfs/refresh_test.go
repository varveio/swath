// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package localfs

import (
	"errors"
	"slices"
	"testing"
	"time"
	"unsafe"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// TestCaptureRejectsIncompleteWalk: a walk that is not evidence of the
// whole directory, or a row the part cannot hold, is refused.
func TestCaptureRejectsIncompleteWalk(t *testing.T) {
	now := time.Now()
	complete := listing.WalkSummary{Complete: true, Entries: 1, Evidence: listing.Evidence{Started: &now, Finished: &now, Unlocated: new(int64)}}
	two := complete
	two.Entries = 2
	unlocated := complete
	unlocated.Evidence.Unlocated = nil
	unread := complete
	unread.Complete, unread.Unread = false, 1
	self := refreshRow("a/", KindDir)
	link := refreshRow("a/link", KindSymlink)
	for _, tc := range []struct {
		name    string
		rows    []Row
		summary listing.WalkSummary
		walkErr error
		budget  int64
		want    error
	}{
		{"unfinished", []Row{self}, listing.WalkSummary{}, nil, 1024, live.ErrRefreshIncomplete},
		{"failed", []Row{self}, complete, listing.ErrUnavailable, 1024, live.ErrRefreshIncomplete},
		{"not found after rows", []Row{self}, complete, listing.ErrNotFound, 1024, live.ErrRefreshIncomplete},
		{"not a directory", nil, complete, listing.ErrNotDirectory, 1024, live.ErrRefreshIncomplete},
		{"unread", []Row{self}, unread, nil, 1024, live.ErrRefreshIncomplete},
		{"unlocated", []Row{self}, unlocated, nil, 1024, live.ErrRefreshIncomplete},
		{"miscounted", []Row{self}, two, nil, 1024, live.ErrRefreshIncomplete},
		{"missing self", []Row{refreshRow("a/sub/", KindDir)}, complete, nil, 1024, live.ErrRefreshIncomplete},
		{"link target unread", []Row{self, link}, two, nil, 1024, live.ErrRefreshIncomplete},
		{"unknown kind", []Row{self, refreshRow("a/what", KindUnknown)}, two, nil, 1024, listing.ErrUnsupported},
		{"lexical sibling", []Row{self, refreshRow("a0/", KindDir)}, two, nil, 1024, listing.ErrInvalidRequest},
		{"budget", []Row{self}, complete, nil, 129, live.ErrRefreshBudget},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := walkedCapture(tc.budget)
			c.take(tc.rows)
			if _, err := c.check(tc.summary, tc.walkErr); !errors.Is(err, tc.want) {
				t.Fatalf("check = %v, want %v", err, tc.want)
			}
		})
	}

	absent := complete
	absent.Entries = 0
	if a, err := walkedCapture(1024).check(absent, listing.ErrNotFound); err != nil || !a {
		t.Fatalf("a walk that found the directory absent: %v, %v", a, err)
	}
}

// TestReadAs: a listing that records no metadata tier, an unknown one, or
// columns a refresh does not read, is refused (the links tier, which the
// store refuses, is TestRefuses'); the names tier is read at
// stat and kept as kinds alone.
func TestReadAs(t *testing.T) {
	for _, tc := range []struct {
		name      string
		collected *reader.Collected
	}{
		{"nothing recorded", nil},
		{"no tier", &reader.Collected{Columns: []string{"link_target"}}},
		{"an unknown tier", &reader.Collected{Metadata: new("xattrs"), Columns: []string{}}},
		{"another column", &reader.Collected{Metadata: new("stat"), Columns: []string{"link_target", "owner_id"}}},
		{"link targets at the names tier", &reader.Collected{Metadata: new("names"), Columns: []string{"link_target"}}},
		{"no list of columns", &reader.Collected{Metadata: new("stat")}},
	} {
		if _, _, err := readAs(tc.collected); !errors.Is(err, live.ErrRefreshIncompatible) {
			t.Errorf("%s: readAs = %v, want live.ErrRefreshIncompatible", tc.name, err)
		}
	}
	opt, names, err := readAs(&reader.Collected{Metadata: new("names"), Columns: []string{}})
	if err != nil || !names || opt.Fields != Stat || opt.LinkTarget {
		t.Fatalf("names: %+v, %v, %v", opt, names, err)
	}
}

// TestAncestorsAndRanges: the directories above a prefix and below the
// root, and the key ranges a refresh of it replaces, in key order.
func TestAncestorsAndRanges(t *testing.T) {
	if got := ancestorsOf("a/b!/c/"); !slices.Equal(got, []string{"a/", "a/b!/"}) {
		t.Fatalf("ancestorsOf = %q", got)
	}
	if got := ancestorsOf("f/"); got != nil {
		t.Fatalf("ancestorsOf a top-level directory = %q", got)
	}
	ranges := replacedRanges("a/b!/c/")
	var keys []string
	for i, r := range ranges {
		keys = append(keys, string(r.Start), string(r.End))
		if i > 0 && string(ranges[i-1].End) > string(r.Start) {
			t.Fatalf("range %d overlaps or precedes range %d", i, i-1)
		}
	}
	want := []string{"a", "a\x00", "a/", "a/\x00", "a/b!", "a/b!\x00", "a/b!/", "a/b!/\x00", "a/b!/c", "a/b!/c\x00", "a/b!/c/", "a/b!/c0"}
	if !slices.Equal(keys, want) {
		t.Fatalf("replacedRanges = %q, want %q", keys, want)
	}
}

// TestCaptureCopies: the capture keeps the values it took, not the walk's
// after the walk reused their bytes.
func TestCaptureCopies(t *testing.T) {
	c := walkedCapture(1024)
	buf := []byte("a/")
	self := refreshRow("", KindDir)
	self.Key = unsafe.String(&buf[0], len(buf)) // as the walk's keys view its buffers
	c.take([]Row{self})
	buf[0] = 'x'
	if len(c.rows) != 1 || c.rows[0].Key != "a/" {
		t.Fatalf("the capture kept %+v, want the key before reuse", c.rows)
	}
}

// walkedCapture is a capture of "a/" for a default local listing, its rows what
// the test hands to take.
func walkedCapture(budget int64) *capture {
	return &capture{prefix: "a/", linkTargets: true, remaining: budget}
}

// refreshRow is a row of kind with every stat value, zero but its time.
func refreshRow(key string, kind Kind) Row {
	return Row{Key: key, Data: Entry{Kind: kind, Mtime: 1_700_000_000_000_000, Present: HasStat}}
}
