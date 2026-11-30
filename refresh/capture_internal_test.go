// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/varveio/swath/internal/source/localfs"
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
	self := row("a/", localfs.KindDir)
	link := row("a/link", localfs.KindSymlink)
	for _, tc := range []struct {
		name    string
		rows    []localfs.Row
		summary listing.WalkSummary
		walkErr error
		budget  int64
		want    error
	}{
		{"unfinished", []localfs.Row{self}, listing.WalkSummary{}, nil, 1024, ErrIncompleteWalk},
		{"failed", []localfs.Row{self}, complete, listing.ErrUnavailable, 1024, ErrIncompleteWalk},
		{"not found after rows", []localfs.Row{self}, complete, listing.ErrNotFound, 1024, ErrIncompleteWalk},
		{"not a directory", nil, complete, listing.ErrNotDirectory, 1024, ErrIncompleteWalk},
		{"unread", []localfs.Row{self}, unread, nil, 1024, ErrIncompleteWalk},
		{"unlocated", []localfs.Row{self}, unlocated, nil, 1024, ErrIncompleteWalk},
		{"miscounted", []localfs.Row{self}, two, nil, 1024, ErrIncompleteWalk},
		{"missing self", []localfs.Row{row("a/sub/", localfs.KindDir)}, complete, nil, 1024, ErrIncompleteWalk},
		{"link target unread", []localfs.Row{self, link}, two, nil, 1024, ErrIncompleteWalk},
		{"unknown kind", []localfs.Row{self, row("a/what", localfs.KindUnknown)}, two, nil, 1024, listing.ErrUnsupported},
		{"lexical sibling", []localfs.Row{self, row("a0/", localfs.KindDir)}, two, nil, 1024, listing.ErrInvalidRequest},
		{"budget", []localfs.Row{self}, complete, nil, 129, ErrRowBudgetExceeded},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := walked(tc.budget)
			c.take(tc.rows)
			if _, err := c.check(tc.summary, tc.walkErr); !errors.Is(err, tc.want) {
				t.Fatalf("check = %v, want %v", err, tc.want)
			}
		})
	}

	absent := complete
	absent.Entries = 0
	if a, err := walked(1024).check(absent, listing.ErrNotFound); err != nil || !a {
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
		if _, _, err := readAs(tc.collected); !errors.Is(err, ErrIncompatibleDataset) {
			t.Errorf("%s: readAs = %v, want ErrIncompatibleDataset", tc.name, err)
		}
	}
	opt, names, err := readAs(&reader.Collected{Metadata: new("names"), Columns: []string{}})
	if err != nil || !names || opt.Fields != localfs.Stat || opt.LinkTarget {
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
		keys = append(keys, string(r.start), string(r.end))
		if i > 0 && string(ranges[i-1].end) > string(r.start) {
			t.Fatalf("range %d overlaps or precedes range %d", i, i-1)
		}
	}
	want := []string{"a", "a\x00", "a/", "a/\x00", "a/b!", "a/b!\x00", "a/b!/", "a/b!/\x00", "a/b!/c", "a/b!/c\x00", "a/b!/c/", "a/b!/c0"}
	if !slices.Equal(keys, want) {
		t.Fatalf("replacedRanges = %q, want %q", keys, want)
	}
}

// TestWritePartLeavesNothingOnFailure: a part the writer refuses, here for
// a link target longer than the schema holds, and a cancelled write leave
// no file under patches/.
func TestWritePartLeavesNothingOnFailure(t *testing.T) {
	link := row("a/link", localfs.KindSymlink)
	link.Data.LinkTarget, link.Data.Present = strings.Repeat("x", 5000), link.Data.Present|localfs.HasLink
	dir := t.TempDir()
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if _, err := writePart(context.Background(), root, []localfs.Row{row("a/", localfs.KindDir), link}); err == nil {
		t.Fatal("writePart of an over-long link target succeeded")
	}
	assertEmpty(t, filepath.Join(dir, partDir))

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := writePart(cancelled, root, []localfs.Row{row("a/", localfs.KindDir)}); !errors.Is(err, context.Canceled) {
		t.Fatalf("writePart = %v, want context cancellation", err)
	}
	assertEmpty(t, filepath.Join(dir, partDir))
}

// TestCaptureCopies: the capture keeps the values it took, not the walk's
// after the walk reused their bytes.
func TestCaptureCopies(t *testing.T) {
	c := walked(1024)
	buf := []byte("a/")
	self := row("", localfs.KindDir)
	self.Key = unsafe.String(&buf[0], len(buf)) // as the walk's keys view its buffers
	c.take([]localfs.Row{self})
	buf[0] = 'x'
	if len(c.rows) != 1 || c.rows[0].Key != "a/" {
		t.Fatalf("the capture kept %+v, want the key before reuse", c.rows)
	}
}

// walked is a capture of "a/" for a default local listing, its rows what
// the test hands to take.
func walked(budget int64) *capture {
	return &capture{prefix: "a/", linkTargets: true, remaining: budget}
}

// row is a row of kind with every stat value, zero but its time.
func row(key string, kind localfs.Kind) localfs.Row {
	return localfs.Row{Key: key, Data: localfs.Entry{Kind: kind, Mtime: 1_700_000_000_000_000, Present: localfs.HasStat}}
}

// assertEmpty checks that dir holds nothing, a temporary file included.
func assertEmpty(t *testing.T, dir string) {
	t.Helper()
	names, err := os.ReadDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 0 {
		t.Fatalf("%s holds %v", dir, names)
	}
}

// TestClockSteppedBack: a read whose window ends before it starts on the
// wall clock dates nothing: ErrIncompleteWalk. time.Unix carries no
// monotonic reading, as a clock stepped back during the read shows it.
func TestClockSteppedBack(t *testing.T) {
	started, finished := time.Unix(100, 0), time.Unix(99, 0)
	r := reading{summary: listing.WalkSummary{Evidence: listing.Evidence{Started: &started, Finished: &finished}}}
	if _, err := r.dated(replacedRanges("f/")); !errors.Is(err, ErrIncompleteWalk) {
		t.Fatalf("a window that ends before it starts: %v, want ErrIncompleteWalk", err)
	}
	r.ancestors = []ancestor{{window: window{started, finished}}}
	r.summary.Evidence.Started, r.summary.Evidence.Finished = &finished, &started
	if _, err := r.dated(replacedRanges("a/f/")); !errors.Is(err, ErrIncompleteWalk) {
		t.Fatalf("an ancestor's window that ends before it starts: %v, want ErrIncompleteWalk", err)
	}
}
