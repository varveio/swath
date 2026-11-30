// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source/localfs"
)

// TestWritePartLeavesNothingOnFailure: a part the writer refuses, here for
// a link target longer than the schema holds, and a cancelled write leave
// no file under patches/.
func TestWritePartLeavesNothingOnFailure(t *testing.T) {
	link := row("a/link", localfs.KindSymlink)
	link.Data.LinkTarget, link.Data.Present = strings.Repeat("x", 5000), link.Data.Present|localfs.HasLink
	ds := t.TempDir()
	d := openDir(t, ds)
	s, rows := erased(row("a/", localfs.KindDir), link)
	if _, err := writePart(context.Background(), d, s, rows); err == nil {
		t.Fatal("writePart of an over-long link target succeeded")
	}
	assertEmpty(t, filepath.Join(ds, partDir))

	cancelled, cancel := context.WithCancel(context.Background())
	cancel()
	s, rows = erased(row("a/", localfs.KindDir))
	if _, err := writePart(cancelled, d, s, rows); !errors.Is(err, context.Canceled) {
		t.Fatalf("writePart = %v, want context cancellation", err)
	}
	assertEmpty(t, filepath.Join(ds, partDir))
}

func openDir(t *testing.T, path string) *dataset.Dir {
	t.Helper()
	d, err := dataset.OpenDir(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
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

// row is a local row of kind with every stat value, zero but its time.
func row(key string, kind localfs.Kind) localfs.Row {
	return localfs.Row{Key: key, Data: localfs.Entry{Kind: kind, Mtime: 1_700_000_000_000_000, Present: localfs.HasStat}}
}

// erased is rows as a local listing's part writes them (schema.Erase).
func erased(rows ...localfs.Row) (*schema.Schema[schema.Ref], []schema.Row[schema.Ref]) {
	return schema.Erase(&localfs.Schema, rows)
}
