// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh_test

import (
	"fmt"
	"path/filepath"
	"slices"
	"testing"

	"github.com/varveio/swath/command"
	"github.com/varveio/swath/refresh"
)

// TestPrepareLocal: on every platform a local source lists on, after a
// tree changes and the directories that changed are refreshed, every view
// read of the new version answers what a fresh listing of the tree
// answers; a directory found absent leaves its keys empty; and a refresh
// names the rows of the directories themselves and what lies below them
// as parts of their own.
func TestPrepareLocal(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	first := initialDigest(t, ds)
	before := reads(t, openVersion(t, ds, first), root)

	mk(t, root, "a/b/new", "a/n/", "a/n/q", "f/sub/z/", "f/sub/z/deep")
	rm(t, root, "f/x")
	rm(t, root, "p/h")
	settle(t, root)
	src := openSource(t, root)
	version := first
	for _, prefix := range []string{"a/b/", "a/n/", "f/", "p/h/"} {
		res := prepare(t, src, ds, version, prefix)
		if res.Absent != (prefix == "p/h/") {
			t.Fatalf("%s: Absent %v", prefix, res.Absent)
		}
		if prefix == "a/b/" {
			if parts := refreshPartsOf(t, ds, res.ManifestSHA256); len(parts) != 2 {
				t.Fatalf("the refresh of a/b/ names parts %q, want two: the rows of a/ and a/b/, and what lies below a/b/", parts)
			}
			want := []string{`"a"`, `"a\x00"`, `"a/"`, `"a/\x00"`, `"a/b"`, `"a/b\x00"`, `"a/b/"`, `"a/b0"`}
			if got := rangeKeys(res.Replaced); !slices.Equal(got, want) {
				t.Fatalf("the refresh of a/b/ replaced %q, want %q", got, want)
			}
		}
		version = res.ManifestSHA256
	}

	fresh := listTree(t, root)
	want := reads(t, openVersion(t, fresh, initialDigest(t, fresh)), root)
	compareReads(t, "the refreshed version", reads(t, openVersion(t, ds, version), root), want)
	compareReads(t, "the first version", reads(t, openVersion(t, ds, first), root), before)
}

// TestPrepareLocalSeveralParts: with parts cut small, a refresh of a
// directory of a few thousand entries writes several parts, and the new
// version's entries under the directory are a fresh listing's.
func TestPrepareLocalSeveralParts(t *testing.T) {
	defer func(size int64) { *refresh.PartSize = size }(*refresh.PartSize)
	*refresh.PartSize = 256

	root := filepath.Join(t.TempDir(), "tree")
	var names []string
	for d := range 40 {
		for f := range 60 {
			names = append(names, fmt.Sprintf("big/d%02d/f%02d", d, f))
		}
	}
	mk(t, root, names...)
	mk(t, root, "after", "big-file")
	coarse := func(o *command.ListOptions) { o.PartMaxRows = 500 }
	ds := listTree(t, root, coarse)
	first := initialDigest(t, ds)

	rm(t, root, "big/d07")
	mk(t, root, "big/d11/new", "big/d40/", "big/d40/only")
	settle(t, root)
	res := prepare(t, openSource(t, root), ds, first, "big/")
	if parts := refreshPartsOf(t, ds, res.ManifestSHA256); len(parts) < 5 {
		t.Fatalf("the refresh wrote %d parts, want several", len(parts))
	}
	if res.Summary.Entries != 39*61+3+1 {
		t.Fatalf("the refresh read %d entries, want every one under big/ and its own", res.Summary.Entries)
	}

	fresh := listTree(t, root, coarse)
	got, want := walkRows(t, openVersion(t, ds, res.ManifestSHA256), ""), walkRows(t, openVersion(t, fresh, initialDigest(t, fresh)), "")
	if !slices.Equal(got, want) {
		t.Fatalf("the refreshed version holds %d entries, a fresh listing %d, or they differ", len(got), len(want))
	}
}
