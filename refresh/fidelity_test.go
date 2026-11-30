// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package refresh_test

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
)

// fidelityTree has regular files of distinct modes, a hard-linked pair,
// directories, an empty one among them, symbolic links to a file, to a
// directory and to nothing, a FIFO and a socket, in "top/d/", the
// directory the test
// refreshes, below "top/", which the refresh restates.
var fidelityTree = []struct {
	name   string
	mode   fs.FileMode
	link   string // a symbolic link's target
	hardOf string // a hard link's other name
	kind   string // "fifo" or "socket" for those, else ""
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
	{name: "top/d/fifo", mode: 0o600, kind: "fifo"},
	{name: "top/d/sock", mode: 0o700, kind: "socket"},
}

// TestRowsMatchListing: at each metadata tier, with and without link
// targets, every row a refresh of an unchanged directory writes, and the
// row of the directory it restates above it, is, column for column, the
// row a full listing of the same tree wrote for the same entry; after the
// tree changes, the refreshed rows of the new version are a fresh
// listing's.
func TestRowsMatchListing(t *testing.T) {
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
			first := initialDigest(t, ds)
			src := openSource(t, root)

			res := prepare(t, src, ds, first, "top/d/")
			patched := rawRows(t, openPart(t, ds, res.ManifestSHA256), "top/")
			listed := rawRows(t, openDataset(t, ds, first), "top/")
			delete(listed, "top/other") // neither the directory nor restated
			compareRows(t, "the part", patched, listed)

			rm(t, root, "top/d/x")
			mk(t, root, "top/d/new", "top/d/sub/deeper/")
			if err := os.Symlink("../f1", filepath.Join(root, "top/d/sub/lnew")); err != nil {
				t.Fatal(err)
			}
			if err := os.Chmod(filepath.Join(root, "top/d/ro"), 0o400); err != nil {
				t.Fatal(err)
			}
			setTimes(t, root)

			res = prepare(t, src, ds, first, "top/d/")
			refreshed := rawRows(t, openDataset(t, ds, res.ManifestSHA256), "top/")
			freshDS := listTree(t, root, tier.opt)
			fresh := rawRows(t, openDataset(t, freshDS, initialDigest(t, freshDS)), "top/")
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
		case e.kind == "fifo":
			err = unix.Mkfifo(p, 0o600)
		case e.kind == "socket":
			err = bindSocket(t, p)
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

// bindSocket leaves a socket's name at p. It binds the name relative to
// p's directory, which it makes the test's working directory for the rest
// of the test: a socket's address holds at most 104 bytes on macOS (108 on
// Linux), which a path under t.TempDir() there can pass.
func bindSocket(t *testing.T, p string) error {
	fd, err := unix.Socket(unix.AF_UNIX, unix.SOCK_STREAM, 0)
	if err != nil {
		return err
	}
	defer unix.Close(fd)
	t.Chdir(filepath.Dir(p))
	return unix.Bind(fd, &unix.SockaddrUnix{Name: filepath.Base(p)})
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

// openPart opens the part under patches/ that version of ds names as the
// one part of a dataset of its own, every row of the file as written: a
// directory that links the file, with a manifest that names all of it. A
// version holds every row of the part it writes, so its entries of the
// file give the file's first and last keys.
func openPart(t *testing.T, ds, version string) *reader.Dataset {
	t.Helper()
	ctx := context.Background()
	part := refreshPartOf(t, ds, version)
	m := openDataset(t, ds, version).Metadata().Manifest
	entry := seekparquet.PartEntry{}
	for _, e := range m.Parts {
		if e.File.Path != part {
			continue
		}
		if entry.File.Path == "" {
			entry = seekparquet.PartEntry{File: e.File, Rows: e.File.Rows, MinKey: e.MinKey}
		}
		entry.MaxKey = e.MaxKey
	}

	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "patches"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(ds, filepath.FromSlash(part)), filepath.Join(dir, filepath.FromSlash(part))); err != nil {
		t.Fatal(err)
	}
	b, err := seekparquet.MarshalManifest(seekparquet.Manifest{Key: m.Key, Version: m.Version, SchemaID: m.SchemaID, Extensions: m.Extensions,
		Parts: []seekparquet.PartEntry{entry}})
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, seekparquet.ManifestName), b, 0o644); err != nil {
		t.Fatal(err)
	}

	d, err := reader.OpenDir(ctx, dir, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	if err := d.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}
	return d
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
			t.Errorf("%s: key %q: in the part %v, in the listing %v", what, key, inGot, inWant)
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
