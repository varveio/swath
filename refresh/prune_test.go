// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package refresh_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/refresh"
)

// pruneFixture is a listing with three later versions: f/ and p/
// refreshed from the first, then a/b/ from f/'s, which so shares f/'s part,
// and the temporary files and the spill directory a crash left; it returns
// the tree, the dataset directory and the versions' digests.
func pruneFixture(t *testing.T) (root, ds string, versions []string) {
	t.Helper()
	root = filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds = listTree(t, root)
	first := initialDigest(t, ds)
	mk(t, root, "a/b/new", "f/new", "p/new")
	src := openSource(t, root)
	v1 := prepare(t, src, ds, first, "f/").ManifestSHA256
	v2 := prepare(t, src, ds, first, "p/").ManifestSHA256
	v3 := prepare(t, src, ds, v1, "a/b/").ManifestSHA256
	spill := filepath.Join(ds, "patches", ".part-89ab-spill.tmp", "spill-1")
	if err := os.MkdirAll(spill, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"manifests/.manifest-0123.tmp", "patches/.part-4567.tmp", "patches/.part-89ab-spill.tmp/spill-1/00000001.spill"} {
		if err := os.WriteFile(filepath.Join(ds, filepath.FromSlash(name)), []byte("left"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root, ds, []string{v1, v2, v3}
}

// TestPruneKeepsNone: with nothing kept, the listing is as first written
// and reads as before; every version, part and temporary file a
// preparation wrote is gone, and manifests/ and patches/ with them; a
// second Prune finds nothing to do.
func TestPruneKeepsNone(t *testing.T) {
	root, ds, _ := pruneFixture(t)
	first := initialDigest(t, ds)
	before := reads(t, openVersion(t, ds, first), root)

	for range 2 {
		if err := refresh.Prune(context.Background(), ds, nil); err != nil {
			t.Fatal(err)
		}
		for _, dir := range []string{"manifests", "patches"} {
			if _, err := os.Lstat(filepath.Join(ds, dir)); !errors.Is(err, fs.ErrNotExist) {
				t.Fatalf("%s/ after Prune: %v, want it removed", dir, err)
			}
		}
		compareReads(t, "the first version after Prune", reads(t, openVersion(t, ds, first), root), before)
	}
}

// TestPruneKeepsOne: the kept version opens and reads as before; the
// others do not open; parts only they named are gone and the part the kept
// one shares with them stays.
func TestPruneKeepsOne(t *testing.T) {
	root, ds, versions := pruneFixture(t)
	kept := versions[2] // a/b/ on top of f/'s version
	before := reads(t, openVersion(t, ds, kept), root)
	keptParts := refreshPartsOf(t, ds, kept)
	shared := refreshPartsOf(t, ds, versions[0])
	if !slices.Contains(keptParts, shared[0]) {
		t.Fatalf("the fixture's kept version %v does not share %v's part", keptParts, shared)
	}

	if err := refresh.Prune(context.Background(), ds, []string{kept}); err != nil {
		t.Fatal(err)
	}
	compareReads(t, "the kept version after Prune", reads(t, openVersion(t, ds, kept), root), before)
	for _, v := range versions[:2] {
		if _, err := reader.OpenDirVersion(context.Background(), ds, v, seekparquet.OpenOptions{}); err == nil {
			t.Errorf("version %s opens after Prune", v)
		}
	}
	got := dirNames(t, filepath.Join(ds, "patches"))
	var want []string
	for _, p := range keptParts {
		want = append(want, strings.TrimPrefix(p, "patches/"))
	}
	slices.Sort(got)
	slices.Sort(want)
	if !slices.Equal(got, want) {
		t.Fatalf("patches/ holds %v after Prune, want the kept version's %v", got, want)
	}
	if got := dirNames(t, filepath.Join(ds, "manifests")); !slices.Equal(got, []string{kept + ".json"}) {
		t.Fatalf("manifests/ holds %v, want the kept version's alone", got)
	}
}

// TestPruneLeavesWhatItDoesNotOwn: a directory that holds a file Prune
// does not own stays, with the file, when nothing is kept; the other goes.
func TestPruneLeavesWhatItDoesNotOwn(t *testing.T) {
	_, ds, _ := pruneFixture(t)
	notes := filepath.Join(ds, "manifests", "notes.txt")
	if err := os.WriteFile(notes, []byte("a program's own"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := refresh.Prune(context.Background(), ds, nil); err != nil {
		t.Fatal(err)
	}
	if got := dirNames(t, filepath.Join(ds, "manifests")); !slices.Equal(got, []string{"notes.txt"}) {
		t.Fatalf("manifests/ holds %v, want the program's file alone", got)
	}
	if _, err := os.Lstat(filepath.Join(ds, "patches")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("patches/ after Prune: %v, want it removed", err)
	}
}

// TestPruneRefuses: a kept digest that names no version, a malformed one,
// and manifests or patches that is a symbolic link fail with nothing
// removed.
func TestPruneRefuses(t *testing.T) {
	_, ds, _ := pruneFixture(t)
	snapshot := func() []string {
		return append(dirNames(t, filepath.Join(ds, "manifests")), dirNames(t, filepath.Join(ds, "patches"))...)
	}
	before := snapshot()

	if err := refresh.Prune(context.Background(), ds, []string{strings.Repeat("0", 64)}); err == nil {
		t.Error("a kept digest that names nothing: Prune succeeded")
	}
	if err := refresh.Prune(context.Background(), ds, []string{"not-a-digest"}); err == nil {
		t.Error("a malformed kept digest: Prune succeeded")
	}
	if got := snapshot(); !slices.Equal(got, before) {
		t.Fatalf("a refused Prune removed files: %v, was %v", got, before)
	}

	for _, dir := range []string{"manifests", "patches"} {
		_, ds, _ := pruneFixture(t)
		real := filepath.Join(t.TempDir(), dir)
		if err := os.Rename(filepath.Join(ds, dir), real); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(real, filepath.Join(ds, dir)); err != nil {
			t.Fatal(err)
		}
		names := dirNames(t, real)
		if err := refresh.Prune(context.Background(), ds, nil); err == nil {
			t.Errorf("%s/ a symbolic link: Prune succeeded", dir)
		}
		if got := dirNames(t, real); !slices.Equal(got, names) {
			t.Errorf("%s/ a symbolic link: Prune removed %v of %v", dir, got, names)
		}
	}
}

// TestPruneKeepsWhatManifestJSONNames: a listing whose manifest.json names
// parts with the temporary names a preparation gives, in patches/ and in
// manifests/, as an imported layout may, keeps them through a Prune with
// nothing kept, and still opens and reads as before.
func TestPruneKeepsWhatManifestJSONNames(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	manifest := filepath.Join(ds, seekparquet.ManifestName)
	b, err := os.ReadFile(manifest)
	if err != nil {
		t.Fatal(err)
	}
	parts := openDataset(t, ds, digest(b)).Metadata().Manifest.Files()
	if len(parts) < 2 {
		t.Fatalf("the fixture has %d parts, want at least 2", len(parts))
	}
	moved := []string{"patches/.part-import.tmp", "manifests/.manifest-import.tmp"}
	for i, to := range moved {
		from := parts[len(parts)-1-i].Path
		if err := os.MkdirAll(filepath.Join(ds, filepath.Dir(to)), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(filepath.Join(ds, filepath.FromSlash(from)), filepath.Join(ds, filepath.FromSlash(to))); err != nil {
			t.Fatal(err)
		}
		b = []byte(strings.Replace(string(b), `"`+from+`"`, `"`+to+`"`, 1))
	}
	if err := os.WriteFile(manifest, b, 0o644); err != nil {
		t.Fatal(err)
	}
	first := initialDigest(t, ds)
	before := reads(t, openVersion(t, ds, first), root)

	if err := refresh.Prune(context.Background(), ds, nil); err != nil {
		t.Fatal(err)
	}
	for _, name := range moved {
		if _, err := os.Stat(filepath.Join(ds, filepath.FromSlash(name))); err != nil {
			t.Errorf("%s, named by manifest.json, after Prune: %v", name, err)
		}
	}
	compareReads(t, "the first version after Prune", reads(t, openVersion(t, ds, first), root), before)
}

// TestPruneKeepsWhatAStagingNameHolds: a part a kept manifest names is
// never removed, wherever it lies: a directory under patches/ whose name
// is one a preparation gives its staging, holding a part manifest.json
// names, stays with what it holds, and the listing reads as before; a
// staging directory beside it that holds no named part is removed.
func TestPruneKeepsWhatAStagingNameHolds(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)

	// The listing's first part moves into patches/.part-import.tmp/, and
	// manifest.json names it there.
	path := filepath.Join(ds, seekparquet.ManifestName)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	m, err := seekparquet.ParseManifest(raw, seekparquet.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	const named = "patches/.part-import.tmp/chunk.parquet"
	old := m.Parts[0].File.Path
	if err := os.MkdirAll(filepath.Join(ds, "patches", ".part-import.tmp"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Rename(filepath.Join(ds, filepath.FromSlash(old)), filepath.Join(ds, filepath.FromSlash(named))); err != nil {
		t.Fatal(err)
	}
	for i := range m.Parts {
		if m.Parts[i].File.Path == old {
			m.Parts[i].File.Path = named
		}
	}
	if raw, err = seekparquet.MarshalManifest(m); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
	first := initialDigest(t, ds)
	before := walkRows(t, openVersion(t, ds, first), "")

	unnamed := filepath.Join(ds, "patches", ".part-dead-spill.tmp")
	if err := os.MkdirAll(filepath.Join(unnamed, "spill-1"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(unnamed, "spill-1", "00000001.spill"), []byte("left"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := refresh.Prune(context.Background(), ds, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := os.Stat(filepath.Join(ds, filepath.FromSlash(named))); err != nil {
		t.Fatalf("the part manifest.json names: %v", err)
	}
	if _, err := os.Lstat(unnamed); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("the staging directory that holds no named part: %v, want it removed", err)
	}
	compareEntries(t, "the listing after Prune", walkRows(t, openVersion(t, ds, first), ""), before)
}
