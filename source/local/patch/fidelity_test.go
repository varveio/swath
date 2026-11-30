// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package patch_test

import (
	"context"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"
	"golang.org/x/sys/unix"

	"github.com/varveio/swath/command"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
	"github.com/varveio/swath/source/local/patch"
)

// fidelityTree has regular files of distinct modes, a hard-linked pair,
// directories, an empty one among them, and symbolic links to a file, to
// a directory and to nothing, in "top/d/", the directory the test
// captures, below "top/", which it restates.
var fidelityTree = []struct {
	name   string
	mode   fs.FileMode
	link   string // a symbolic link's target
	hardOf string // a hard link's other name
}{
	{name: "top/", mode: 0o755},
	{name: "top/other", mode: 0o644},
	{name: "top/d/", mode: 0o711},
	{name: "top/d/f1", mode: 0o640},
	{name: "top/d/hard", hardOf: "top/d/f1"},
	{name: "top/d/x", mode: 0o755},
	{name: "top/d/ro", mode: 0o444},
	{name: "top/d/sub/", mode: 0o750},
	{name: "top/d/sub/f2", mode: 0o600},
	{name: "top/d/empty/", mode: 0o700},
	{name: "top/d/lfile", link: "f1"},
	{name: "top/d/ldir", link: "sub"},
	{name: "top/d/dangling", link: "nowhere"},
}

// TestCaptureMatchesListingRows: at each metadata tier, with and without
// link targets, every row of a captured directory and of the directory
// restated above it is, column for column, the row a full listing of the
// same tree wrote for the same entry; after the tree changes, the
// refreshed rows of the version Apply writes are a fresh listing's.
func TestCaptureMatchesListingRows(t *testing.T) {
	tiers := []struct {
		name string
		opt  func(*command.ListOptions)
	}{
		{"stat", func(*command.ListOptions) {}},
		{"stat without link targets", func(o *command.ListOptions) { o.NoLinkTarget = true }},
		{"names", func(o *command.ListOptions) { o.Metadata = "names" }},
	}
	if runtime.GOOS == "linux" {
		tiers = append(tiers, struct {
			name string
			opt  func(*command.ListOptions)
		}{"statx", func(o *command.ListOptions) { o.Metadata = "statx" }})
	}
	for _, tier := range tiers {
		t.Run(tier.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "tree")
			buildFidelityTree(t, root)
			ds := listTree(t, root, tier.opt)
			collected := metadata(t, ds, "").Collected
			src := openSource(t, root)
			r := refresh{"top/d/", []string{"top/"}}

			dir := datasetDir(t)
			res := captureFor(t, src, collected, r, filepath.Join(dir, partName))
			patched := rawRows(t, openPart(t, dir, res), "top/")
			listed := rawRows(t, openDataset(t, ds, ""), "top/")
			delete(listed, "top/other") // neither the directory nor restated
			compareRows(t, "the patch", patched, listed)

			rm(t, root, "top/d/x")
			mk(t, root, "top/d/new", "top/d/sub/deeper/")
			if err := os.Symlink("../f1", filepath.Join(root, "top/d/sub/lnew")); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(filepath.Join(root, "top/d/ro"), 0o400); err != nil {
				t.Fatal(err)
			}
			setTimes(t, root)

			res = captureFor(t, src, collected, r, filepath.Join(ds, "patches", "two", "part-00000.parquet"))
			v := applyAt(t, ds, "patches/two/part-00000.parquet", res)
			refreshed := rawRows(t, openDataset(t, ds, v.Manifest), "top/")
			fresh := rawRows(t, openDataset(t, listTree(t, root, tier.opt), ""), "top/")
			delete(refreshed, "top/other") // setTimes moved its times, and the refresh did not restate it
			delete(fresh, "top/other")
			compareRows(t, "the refreshed version", refreshed, fresh)
		})
	}
}

// buildFidelityTree makes fidelityTree under root, each entry with its
// mode, and sets every entry's times (setTimes).
func buildFidelityTree(t *testing.T, root string) {
	t.Helper()
	for _, e := range fidelityTree {
		p := filepath.Join(root, filepath.FromSlash(e.name))
		var err error
		switch {
		case e.link != "":
			err = os.Symlink(e.link, p)
		case e.hardOf != "":
			err = os.Link(filepath.Join(root, filepath.FromSlash(e.hardOf)), p)
		case strings.HasSuffix(e.name, "/"):
			err = os.MkdirAll(p, 0o700)
		default:
			err = os.WriteFile(p, []byte(e.name), 0o600)
		}
		if err == nil && e.link == "" && e.hardOf == "" {
			err = os.Chmod(p, e.mode)
		}
		if err != nil {
			t.Fatal(err)
		}
	}
	setTimes(t, root)
}

// setTimes gives every entry below root, symbolic links included, its own
// modification time in the past and its own access time in the future: a
// read of the tree does not move an access time then (relatime moves one
// only when it is not after the change and modification times), so two
// listings of an unchanged tree read the same times.
func setTimes(t *testing.T, root string) {
	t.Helper()
	now := time.Now()
	i := 0
	err := filepath.WalkDir(root, func(p string, d fs.DirEntry, err error) error {
		if err != nil || p == root {
			return err
		}
		i++
		mtime := now.Add(-time.Duration(i) * time.Hour).Truncate(time.Microsecond)
		atime := now.Add(time.Hour + time.Duration(i)*time.Minute).Truncate(time.Microsecond)
		if d.Type()&fs.ModeSymlink != 0 {
			return unix.Lutimes(p, []unix.Timeval{unix.NsecToTimeval(atime.UnixNano()), unix.NsecToTimeval(mtime.UnixNano())})
		}
		return os.Chtimes(p, atime, mtime)
	})
	if err != nil {
		t.Fatal(err)
	}
}

// captureFor captures r in src for a listing that collected collected,
// writing the part at path, whose directory it makes.
func captureFor(t *testing.T, src *source.Source, collected *reader.Collected, r refresh, path string) patch.Result {
	t.Helper()
	ctx := context.Background()
	c, err := patch.New(src, []byte(r.prefix), 1<<20, collected)
	if err != nil {
		t.Fatal(err)
	}
	for _, a := range r.ancestors {
		if err := c.AddAncestor(ctx, []byte(a)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.Walk(ctx, listing.WalkRequest{Prefix: []byte(r.prefix)}, nil); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Dir(path), 0o755); err != nil {
		t.Fatal(err)
	}
	res, err := c.Write(ctx, path)
	if err != nil {
		t.Fatal(err)
	}
	return res
}

// applyAt applies the part at part, relative to ds, to ds's first version.
func applyAt(t *testing.T, ds, part string, res patch.Result) patch.Version {
	t.Helper()
	v, err := patch.Apply(context.Background(), openDataset(t, ds, ""), ds, part, res, time.Now())
	if err != nil {
		t.Fatal(err)
	}
	return v
}

func openDataset(t *testing.T, ds, manifest string) *reader.Dataset {
	t.Helper()
	d, err := reader.OpenDir(context.Background(), ds, seekparquet.OpenOptions{ManifestPath: manifest})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

// rawRows is every row of d whose key begins with prefix: each column's
// value as text, by column name, by key.
func rawRows(t *testing.T, d *reader.Dataset, prefix string) map[string]map[string]string {
	t.Helper()
	ctx := context.Background()
	cols, err := d.SeekParquet().Columns(ctx, 0, nil)
	if err != nil {
		t.Fatal(err)
	}
	var names []string
	for _, c := range cols {
		if c.Name != "key" {
			names = append(names, c.Name)
		}
	}
	rows, err := d.SeekParquet().Rows(ctx, seekparquet.Query{
		Selection: seekparquet.Selection{Span: seekparquet.Span{Prefix: []byte(prefix)}},
		Limit:     1 << 20,
		Columns:   names,
	}, nil)
	if err != nil {
		t.Fatal(err)
	}

	out := map[string]map[string]string{}
	for _, row := range rows {
		values := map[string]string{}
		for i, name := range row.Columns {
			values[name] = row.Values[i].String()
		}
		out[string(row.Key)] = values
	}
	if len(out) == 0 {
		t.Fatalf("no rows under %q", prefix)
	}
	return out
}

// compareRows fails naming each key one side lacks and each column whose
// value differs.
func compareRows(t *testing.T, what string, got, want map[string]map[string]string) {
	t.Helper()
	keys := slices.Sorted(func(yield func(string) bool) {
		for k := range got {
			yield(k)
		}
		for k := range want {
			if _, ok := got[k]; !ok {
				yield(k)
			}
		}
	})
	for _, key := range keys {
		g, inGot := got[key]
		w, inWant := want[key]
		if !inGot || !inWant {
			t.Errorf("%s: key %q: in the patch %v, in the listing %v", what, key, inGot, inWant)
			continue
		}
		cols := slices.Sorted(func(yield func(string) bool) {
			for c := range w {
				yield(c)
			}
		})
		if len(g) != len(w) {
			t.Errorf("%s: key %q: %d columns, the listing's has %d", what, key, len(g), len(w))
		}
		for _, c := range cols {
			if g[c] != w[c] {
				t.Errorf("%s: key %q column %s: %s, the listing's is %s", what, key, c, g[c], w[c])
			}
		}
	}
}
