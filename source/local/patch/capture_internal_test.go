// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package patch

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
	"unsafe"

	"github.com/varveio/swath/internal/source/localfs"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// TestCaptureRejectsIncompleteWalk: a walk that is not evidence of the
// whole directory, or a row the part cannot hold, writes nothing.
func TestCaptureRejectsIncompleteWalk(t *testing.T) {
	ctx := context.Background()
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
		{"unfinished", []localfs.Row{self}, listing.WalkSummary{}, nil, 1024, ErrIncomplete},
		{"failed", []localfs.Row{self}, complete, listing.ErrUnavailable, 1024, ErrIncomplete},
		{"not found after rows", []localfs.Row{self}, complete, listing.ErrNotFound, 1024, ErrIncomplete},
		{"unread", []localfs.Row{self}, unread, nil, 1024, ErrIncomplete},
		{"unlocated", []localfs.Row{self}, unlocated, nil, 1024, ErrIncomplete},
		{"miscounted", []localfs.Row{self}, two, nil, 1024, ErrIncomplete},
		{"missing self", []localfs.Row{row("a/sub/", localfs.KindDir)}, complete, nil, 1024, ErrIncomplete},
		{"link target unread", []localfs.Row{self, link}, two, nil, 1024, ErrIncomplete},
		{"special file", []localfs.Row{self, row("a/fifo", localfs.KindFIFO)}, two, nil, 1024, listing.ErrUnsupported},
		{"unknown kind", []localfs.Row{self, row("a/what", localfs.KindUnknown)}, two, nil, 1024, listing.ErrUnsupported},
		{"lexical sibling", []localfs.Row{self, row("a0/", localfs.KindDir)}, two, nil, 1024, listing.ErrInvalidRequest},
		{"budget", []localfs.Row{self}, complete, nil, 129, ErrBudget},
	} {
		t.Run(tc.name, func(t *testing.T) {
			c := walked(tc.budget, tc.summary, tc.walkErr)
			c.take(tc.rows)
			path := filepath.Join(t.TempDir(), "part.parquet")
			if _, err := c.Write(ctx, path); !errors.Is(err, tc.want) {
				t.Fatalf("Write = %v, want %v", err, tc.want)
			}
			assertNothingAt(t, path)
		})
	}
}

// TestCaptureWriteFailureLeavesNothing: a part the writer refuses, here
// for a link target longer than the schema holds, leaves neither the part
// nor its temporary file.
func TestCaptureWriteFailureLeavesNothing(t *testing.T) {
	now := time.Now()
	c := walked(1<<20, listing.WalkSummary{Complete: true, Entries: 2, Evidence: listing.Evidence{Started: &now, Finished: &now, Unlocated: new(int64)}}, nil)
	link := row("a/link", localfs.KindSymlink)
	link.Data.LinkTarget, link.Data.Present = strings.Repeat("x", 5000), link.Data.Present|localfs.HasLink
	c.take([]localfs.Row{row("a/", localfs.KindDir), link})

	path := filepath.Join(t.TempDir(), "part.parquet")
	if _, err := c.Write(context.Background(), path); err == nil {
		t.Fatal("Write of an over-long link target succeeded")
	}
	assertNothingAt(t, path)
}

// TestCaptureCancelCopyAndExisting: Write honours a cancelled ctx and
// leaves nothing, refuses a path that exists, and the capture keeps the
// values it took, not the walk's after the walk reused their bytes.
func TestCaptureCancelCopyAndExisting(t *testing.T) {
	now := time.Now()
	c := walked(1024, listing.WalkSummary{Complete: true, Entries: 1, Evidence: listing.Evidence{Started: &now, Finished: &now, Unlocated: new(int64)}}, nil)
	buf := []byte("a/")
	self := row("", localfs.KindDir)
	self.Key = unsafe.String(&buf[0], len(buf)) // as the walk's keys view its buffers
	c.take([]localfs.Row{self})
	buf[0] = 'x'
	if len(c.rows) != 1 || c.rows[0].Key != "a/" {
		t.Fatalf("the capture kept %+v, want the key before reuse", c.rows)
	}

	path := filepath.Join(t.TempDir(), "part.parquet")
	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	if _, err := c.Write(cancelled, path); !errors.Is(err, context.Canceled) {
		t.Fatalf("Write = %v, want context cancellation", err)
	}
	assertNothingAt(t, path)

	ctx := context.Background()
	if _, err := c.Write(ctx, path); err != nil {
		t.Fatal(err)
	}
	before, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.Write(ctx, path); !errors.Is(err, os.ErrExist) {
		t.Fatalf("Write over an existing file = %v, want os.ErrExist", err)
	}
	if after, err := os.ReadFile(path); err != nil || string(after) != string(before) {
		t.Fatalf("the existing file changed: %v", err)
	}
}

// walked is a capture of "a/" for a default local listing whose walk
// returned summary and walkErr; its rows are what the test hands to take.
func walked(budget int64, summary listing.WalkSummary, walkErr error) *Capture {
	return &Capture{
		prefix:    "a/",
		collected: reader.Collected{Metadata: new("stat"), Columns: []string{"link_target"}},
		remaining: budget,
		walked:    true,
		summary:   summary,
		walkErr:   walkErr,
	}
}

// row is a row of kind with every stat value, zero but its time.
func row(key string, kind localfs.Kind) localfs.Row {
	return localfs.Row{Key: key, Data: localfs.Entry{Kind: kind, Mtime: 1_700_000_000_000_000, Present: localfs.HasStat}}
}

// assertNothingAt checks that path does not exist and that its directory
// holds no temporary file either.
func assertNothingAt(t *testing.T, path string) {
	t.Helper()
	if _, err := os.Lstat(path); !errors.Is(err, os.ErrNotExist) {
		t.Fatalf("%s exists or could not be checked: %v", path, err)
	}
	names, err := os.ReadDir(filepath.Dir(path))
	if err != nil {
		t.Fatal(err)
	}
	if len(names) != 0 {
		t.Fatalf("%s holds %v", filepath.Dir(path), names)
	}
}
