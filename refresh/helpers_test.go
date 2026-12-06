// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh_test

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/command"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/reader/view"
	"github.com/varveio/swath/refresh"
	"github.com/varveio/swath/source"
)

// baseTree is the tree every case starts from: a directory "f/" with
// names that sort between "f" and "f/" beside it, a file "g" and a
// directory "p/h/" that cases turn into each other's kind, and a nested
// "a/b/".
var baseTree = []string{
	"f/", "f/x", "f/sub/", "f/sub/y", "f.txt", "f-1", "f0",
	"g",
	"p/", "p/h/", "p/h/k", "p/z",
	"a/", "a/b/", "a/b/c", "a/b/d/", "a/b/d/e", "a/e", "a/w/",
	"m",
}

// prepare refreshes prefix of the listing in ds at base and fails the test
// on error.
func prepare(t *testing.T, src *source.Source, ds, base, prefix string) refresh.Result {
	t.Helper()
	res, err := refresh.Prepare(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: base, Prefix: []byte(prefix)})
	if err != nil {
		t.Fatalf("Prepare %s: %v", prefix, err)
	}
	return res
}

// listTree lists root with swath's own command into a new dataset
// directory, in parts of at most three rows, so that a refresh cuts parts.
func listTree(t *testing.T, root string, opts ...func(*command.ListOptions)) string {
	t.Helper()
	ds := filepath.Join(t.TempDir(), "ds")
	listInto(t, root, ds, opts...)
	return ds
}

func listInto(t *testing.T, root, ds string, opts ...func(*command.ListOptions)) {
	t.Helper()
	o := command.ListOptions{Source: root, Output: ds, PartMaxRows: 3, Stdout: io.Discard, Stderr: io.Discard}
	for _, f := range opts {
		f(&o)
	}
	if r, err := command.List(context.Background(), o); err != nil {
		t.Fatalf("swath list %s: %v (%+v)", root, err, r)
	}
}

// initialDigest is the SHA-256 of ds's manifest.json, which names the
// listing's first version.
func initialDigest(t *testing.T, ds string) string {
	t.Helper()
	b, err := os.ReadFile(filepath.Join(ds, seekparquet.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	return digest(b)
}

func digest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func openDataset(t *testing.T, ds, version string) *reader.Dataset {
	t.Helper()
	d, err := reader.OpenDirSnapshot(context.Background(), ds, version, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

// openVersion opens the inventory of the dataset at ds, at version.
func openVersion(t *testing.T, ds, version string) *view.Inventory {
	t.Helper()
	d := openDataset(t, ds, version)
	if err := d.CheckSchema(context.Background()); err != nil {
		t.Fatal(err)
	}
	inv, err := view.Open(d)
	if err != nil {
		t.Fatal(err)
	}
	return inv
}

// refreshPartsOf are the parts under patches/ that version names, in key
// order.
func refreshPartsOf(t *testing.T, ds, version string) []string {
	t.Helper()
	var out []string
	for _, f := range openDataset(t, ds, version).Metadata().Manifest.Files() {
		if strings.HasPrefix(f.Path, "patches/") {
			out = append(out, f.Path)
		}
	}
	return out
}

// assertNothingStaged fails the test when ds holds a temporary file of a
// preparation, or a part: what a failed call must not leave.
func assertNothingStaged(t *testing.T, ds string) {
	t.Helper()
	for _, dir := range []string{"patches", "manifests"} {
		if names := dirNames(t, filepath.Join(ds, dir)); len(names) != 0 {
			t.Fatalf("%s holds %v after a failed call", dir, names)
		}
	}
}

// dirNames are the names in dir, none when it does not exist.
func dirNames(t *testing.T, dir string) []string {
	t.Helper()
	entries, err := os.ReadDir(dir)
	if err != nil && !errors.Is(err, os.ErrNotExist) {
		t.Fatal(err)
	}
	var out []string
	for _, e := range entries {
		out = append(out, e.Name())
	}
	return out
}

// assertNoVersion checks that ds holds no manifest but manifest.json, and
// no temporary file of a refresh.
func assertNoVersion(t *testing.T, ds string) {
	t.Helper()
	if names := dirNames(t, filepath.Join(ds, "manifests")); len(names) != 0 {
		t.Fatalf("manifests/ holds %v", names)
	}
	for _, name := range dirNames(t, filepath.Join(ds, "patches")) {
		if strings.HasSuffix(name, ".tmp") {
			t.Fatalf("patches/ holds the temporary file %s", name)
		}
	}
}

// editManifest rewrites manifest.json's extensions.swath through edit.
func editManifest(t *testing.T, ds string, edit func(map[string]any)) {
	t.Helper()
	editManifestAt(t, filepath.Join(ds, seekparquet.ManifestName), edit)
}

// editManifestAt rewrites the extensions.swath of the manifest at p
// through edit, and returns the new bytes.
func editManifestAt(t *testing.T, p string, edit func(map[string]any)) []byte {
	t.Helper()
	b, err := os.ReadFile(p)
	if err != nil {
		t.Fatal(err)
	}
	m, err := seekparquet.ParseManifest(b, seekparquet.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	var ext map[string]map[string]any
	if err := json.Unmarshal(m.Extensions, &ext); err != nil {
		t.Fatal(err)
	}
	edit(ext["swath"])
	if m.Extensions, err = json.Marshal(ext); err != nil {
		t.Fatal(err)
	}
	if b, err = seekparquet.MarshalManifest(m); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(p, b, 0o644); err != nil {
		t.Fatal(err)
	}
	return b
}

// walkRows is every entry at or under prefix in inv, described, in key
// order.
func walkRows(t *testing.T, inv *view.Inventory, prefix string) []string {
	t.Helper()
	var out []string
	if _, err := inv.Walk(context.Background(), listing.WalkRequest{Prefix: []byte(prefix), Workers: 1}, func(b listing.WalkBatch) error {
		for _, e := range b.Entries {
			out = append(out, describe(e))
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	slices.Sort(out)
	return out
}

// describe is every value of e, comparable as text.
func describe(e listing.Entry) string {
	s := fmt.Sprintf("%q %s", e.Key, e.Kind)
	if e.Size != nil {
		s += fmt.Sprintf(" size=%d", *e.Size)
	}
	if e.AllocatedBytes != nil {
		s += fmt.Sprintf(" allocated=%d", *e.AllocatedBytes)
	}
	if e.LastModified != nil {
		s += fmt.Sprintf(" mtime=%d", e.LastModified.UnixMicro())
	}
	if e.StorageClass != nil {
		s += fmt.Sprintf(" class=%s", *e.StorageClass)
	}
	if e.Device != nil {
		s += fmt.Sprintf(" dev=%d", *e.Device)
	}
	if e.Inode != nil {
		s += fmt.Sprintf(" inode=%d", *e.Inode)
	}
	if e.Links != nil {
		s += fmt.Sprintf(" links=%d", *e.Links)
	}
	if e.LinkTarget != nil {
		s += fmt.Sprintf(" target=%q", e.LinkTarget)
	}
	return s
}

// snapshot is what every view read of an inventory answers, as text.
type snapshot map[string]string

// reads reads inv every way the view answers: a Lookup of every key the
// tree at root has or had (each key of baseTree and of the inventory, and
// a file key without its "/"), every page of every directory level at a
// limit of 2, a walk and a summary of every directory and of the root.
func reads(t *testing.T, inv *view.Inventory, root string) snapshot {
	t.Helper()
	ctx := context.Background()
	out := snapshot{}

	var walked []string
	if _, err := inv.Walk(ctx, listing.WalkRequest{Workers: 1}, func(b listing.WalkBatch) error {
		for _, e := range b.Entries {
			walked = append(walked, describe(e))
			out["key "+string(e.Key)] = ""
		}
		return nil
	}); err != nil {
		t.Fatal(err)
	}
	out["walk"] = strings.Join(walked, "\n")

	keys := slices.Clone(baseTree)
	for k := range out {
		if key, ok := strings.CutPrefix(k, "key "); ok {
			keys = append(keys, key)
			delete(out, k)
		}
	}
	keys = append(keys, "f/new", "f/sub/x2", "a/n/", "g/in", "m/n/o", "a/b/c2", "a/e2", "a/b/d/new")
	dirs := []string{""}
	for _, key := range keys {
		for _, k := range []string{key, strings.TrimSuffix(key, "/")} {
			r, err := inv.Lookup(ctx, []byte(k))
			if err != nil {
				t.Fatal(err)
			}
			s := fmt.Sprint(r.State, r.Reason)
			if r.Entry != nil {
				s += " " + describe(*r.Entry)
			}
			out["lookup "+k] = s
		}
		if strings.HasSuffix(key, "/") {
			dirs = append(dirs, key)
		}
	}
	slices.Sort(dirs)
	dirs = slices.Compact(dirs)

	var targets []listing.Target
	for _, dir := range dirs {
		out["page "+dir] = pages(t, inv, dir, 2)
		w, err := inv.Walk(ctx, listing.WalkRequest{Prefix: []byte(dir), Workers: 2}, func(listing.WalkBatch) error { return nil })
		out["walk "+dir] = fmt.Sprint(w.Entries, w.Complete, err)
		targets = append(targets, listing.Target{Key: []byte(dir), Subtree: true})
	}
	sums, _, err := inv.Summarize(ctx, targets, listing.SummaryOptions{Kinds: []listing.Kind{listing.KindFile, listing.KindDir}})
	if err != nil {
		t.Fatal(err)
	}
	for i, s := range sums {
		self := ""
		if s.Self != nil {
			self = describe(*s.Self)
		}
		out["summary "+dirs[i]] = fmt.Sprintf("%v %v %s %+v %v", s.State, s.Reason, self, totals(s.Totals), s.Complete)
	}
	return out
}

// pages reads every page of prefix's level, limit entries at a time.
func pages(t *testing.T, inv *view.Inventory, prefix string, limit int) string {
	t.Helper()
	var out []string
	token := ""
	for {
		p, err := inv.Page(context.Background(), listing.PageRequest{Prefix: []byte(prefix), Limit: limit, Token: token})
		if err != nil {
			return strings.Join(append(out, "error: "+errClass(err)), "\n")
		}
		if p.Self != nil {
			out = append(out, "self "+describe(*p.Self))
		}
		for _, e := range p.Entries {
			out = append(out, describe(e))
		}
		if p.Next == "" {
			return strings.Join(out, "\n")
		}
		token = p.Next
	}
}

func errClass(err error) string {
	for _, c := range []error{listing.ErrNotFound, listing.ErrNotDirectory, listing.ErrInvalidRequest} {
		if errors.Is(err, c) {
			return c.Error()
		}
	}
	return err.Error()
}

func totals(t listing.Totals) string {
	s := fmt.Sprint(t.Entries)
	if t.Bytes != nil {
		s += fmt.Sprintf(" bytes=%d", *t.Bytes)
	}
	if t.AllocatedBytes != nil {
		s += fmt.Sprintf(" allocated=%d", *t.AllocatedBytes)
	}
	if t.Newest != nil {
		s += fmt.Sprintf(" newest=%d", t.Newest.UnixMicro())
	}
	return s
}

// compareReads fails with every read whose answer differs.
func compareReads(t *testing.T, what string, got, want snapshot) {
	t.Helper()
	var diffs []string
	for k, w := range want {
		if g, ok := got[k]; !ok || g != w {
			diffs = append(diffs, fmt.Sprintf("%s:\n got %q\nwant %q", k, g, w))
		}
	}
	for k := range got {
		if _, ok := want[k]; !ok {
			diffs = append(diffs, k+": not read in the fresh listing")
		}
	}
	slices.Sort(diffs)
	if len(diffs) > 0 {
		t.Fatalf("%s answers differently:\n%s", what, strings.Join(diffs, "\n"))
	}
}

// mk makes each path below root: a directory for a name ending in "/",
// else a file holding its own name.
func mk(t *testing.T, root string, names ...string) {
	t.Helper()
	for _, name := range names {
		p := filepath.Join(root, filepath.FromSlash(name))
		if strings.HasSuffix(name, "/") {
			if err := os.MkdirAll(p, 0o755); err != nil {
				t.Fatal(err)
			}
			continue
		}
		if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, []byte(name), 0o644); err != nil {
			t.Fatal(err)
		}
	}
}

// compareEntries fails naming the first entries, as walkRows describes
// them, that only one of got and want holds.
func compareEntries(t *testing.T, what string, got, want []string) {
	t.Helper()
	if slices.Equal(got, want) {
		return
	}
	var only []string
	for _, e := range got {
		if _, ok := slices.BinarySearch(want, e); !ok && len(only) < 6 {
			only = append(only, "got  "+e)
		}
	}
	for _, e := range want {
		if _, ok := slices.BinarySearch(got, e); !ok && len(only) < 12 {
			only = append(only, "want "+e)
		}
	}
	t.Fatalf("%s holds %d entries, a fresh listing %d; the first that differ:\n%s", what, len(got), len(want), strings.Join(only, "\n"))
}

// settle reads every directory below root once. A listing on Windows
// reads a directory's times from its parent's entry, which NTFS brings up
// to date only when a handle on the directory closes: two listings
// moments apart can disagree on a directory changed between them. Once
// each directory was opened and closed they agree, as they always do
// elsewhere.
func settle(t *testing.T, root string) {
	t.Helper()
	err := filepath.WalkDir(root, func(_ string, _ fs.DirEntry, err error) error { return err })
	if err != nil {
		t.Fatal(err)
	}
}

// futureAccess moves the access time of each name below root an hour
// ahead, keeping its modification time: a read does not move it then.
func futureAccess(t *testing.T, root string, names ...string) {
	t.Helper()
	for _, name := range names {
		p := filepath.Join(root, filepath.FromSlash(name))
		info, err := os.Lstat(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Chtimes(p, time.Now().Add(time.Hour), info.ModTime()); err != nil {
			t.Fatal(err)
		}
	}
}

func rm(t *testing.T, root, name string) {
	t.Helper()
	if err := os.RemoveAll(filepath.Join(root, filepath.FromSlash(name))); err != nil {
		t.Fatal(err)
	}
}

func mv(t *testing.T, root, from, to string) {
	t.Helper()
	if err := os.Rename(filepath.Join(root, filepath.FromSlash(from)), filepath.Join(root, filepath.FromSlash(to))); err != nil {
		t.Fatal(err)
	}
}

func rangeKeys(rs []reader.RefreshedRange) []string {
	var out []string
	for _, r := range rs {
		out = append(out, fmt.Sprintf("%q", r.StartKey), fmt.Sprintf("%q", r.EndKey))
	}
	return out
}

func keysOf(es []listing.Entry) []string {
	var out []string
	for _, e := range es {
		out = append(out, string(e.Key))
	}
	return out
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

// openParts opens the parts under patches/ that version of ds names as a
// dataset of their own, every row of each file as the version holds it: a
// directory that links the files, with a manifest of the version's entries
// of them.
func openParts(t *testing.T, ds, version string) *reader.Dataset {
	t.Helper()
	ctx := context.Background()
	m := openDataset(t, ds, version).Metadata().Manifest
	var entries []seekparquet.PartEntry
	for _, e := range m.Parts {
		if strings.HasPrefix(e.File.Path, "patches/") {
			entries = append(entries, e)
		}
	}

	dir := t.TempDir()
	if err := os.Mkdir(filepath.Join(dir, "patches"), 0o755); err != nil {
		t.Fatal(err)
	}
	for _, part := range refreshPartsOf(t, ds, version) {
		if err := os.Link(filepath.Join(ds, filepath.FromSlash(part)), filepath.Join(dir, filepath.FromSlash(part))); err != nil {
			t.Fatal(err)
		}
	}
	b, err := seekparquet.MarshalManifest(seekparquet.Manifest{Key: m.Key, Version: m.Version, SchemaID: m.SchemaID, Extensions: m.Extensions,
		Parts: entries})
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
