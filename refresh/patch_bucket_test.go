// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh_test

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/refresh"
	"github.com/varveio/swath/source"
)

// baseManifest is the manifest of the version of ds named version: its
// manifest.json, or the file under manifests/ a refresh wrote.
func baseManifest(t *testing.T, ds, version string) []byte {
	t.Helper()
	name := filepath.Join(ds, seekparquet.ManifestName)
	if version != initialDigest(t, ds) {
		name = filepath.Join(ds, "manifests", version+".json")
	}
	b, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// readPatch reads prefix of src for the version base of ds into a new
// directory, as another machine would, with what opts set, and returns the
// patch as JSON carries it, what the read reports of itself, and the
// directory.
func readPatch(t *testing.T, src *source.Source, ds, base, prefix string, opts ...func(*refresh.ReadPatchRequest)) (refresh.Patch, refresh.Result, string) {
	t.Helper()
	dir := t.TempDir()
	req := refresh.ReadPatchRequest{Source: src, BaseManifest: baseManifest(t, ds, base), PatchDir: dir, Prefix: []byte(prefix), Workers: 8}
	for _, opt := range opts {
		opt(&req)
	}
	p, read, err := refresh.ReadPatch(context.Background(), req)
	if err != nil {
		t.Fatalf("ReadPatch %s: %v", prefix, err)
	}
	b, err := json.Marshal(p)
	if err != nil {
		t.Fatal(err)
	}
	var carried refresh.Patch
	if err := json.Unmarshal(b, &carried); err != nil {
		t.Fatal(err)
	}
	return carried, read, dir
}

// patched refreshes prefix of the listing in ds at base in two halves,
// ReadPatch and ApplyPatch, the patch carried as JSON, and returns what
// each returned; it fails the test on error.
func patched(t *testing.T, src *source.Source, ds, base, prefix string, opts ...func(*refresh.ReadPatchRequest)) (read, applied refresh.Result) {
	t.Helper()
	return patchedFrom(t, fromDirectory, src, ds, base, prefix, opts...)
}

// patchedFrom is patched, the patch's files opened as from has them.
func patchedFrom(t *testing.T, from filesFrom, src *source.Source, ds, base, prefix string, opts ...func(*refresh.ReadPatchRequest)) (read, applied refresh.Result) {
	t.Helper()
	p, read, dir := readPatch(t, src, ds, base, prefix, opts...)
	applied, err := refresh.ApplyPatch(context.Background(), from(t, applyRequest(ds, base, p, dir)))
	if err != nil {
		t.Fatalf("ApplyPatch %s: %v", prefix, err)
	}
	return read, applied
}

// applyRequest asks ApplyPatch to apply p, its parts in dir, to the
// version base of the listing in ds.
func applyRequest(ds, base string, p refresh.Patch, dir string) refresh.ApplyPatchRequest {
	now := time.Now()
	return refresh.ApplyPatchRequest{DatasetDir: ds, BaseManifestSHA256: base, Patch: p, PatchDir: dir, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Minute)}
}

// filesFrom is a request to apply a patch whose files are in its
// PatchDir, changed in how it has them opened.
type filesFrom func(t *testing.T, req refresh.ApplyPatchRequest) refresh.ApplyPatchRequest

// filesWays are the ways ApplyPatch is given a patch's files, which it
// holds to the same rules.
var filesWays = []struct {
	name string
	from filesFrom
}{
	{"from a directory", fromDirectory},
	{"from a source", fromSource},
}

// fromDirectory has the files opened from PatchDir.
func fromDirectory(_ *testing.T, req refresh.ApplyPatchRequest) refresh.ApplyPatchRequest { return req }

// fromSource has the files opened from a source that alone holds them: it
// takes those there are into memory and removes PatchDir, so that no
// directory has them.
func fromSource(t *testing.T, req refresh.ApplyPatchRequest) refresh.ApplyPatchRequest {
	t.Helper()
	files := &partFiles{files: map[string][]byte{}}
	for _, part := range req.Patch.Parts {
		b, err := os.ReadFile(filepath.Join(req.PatchDir, filepath.FromSlash(part.Path)))
		if errors.Is(err, fs.ErrNotExist) {
			continue
		}
		if err != nil {
			t.Fatal(err)
		}
		files.files[part.Path] = b
	}
	if err := os.RemoveAll(req.PatchDir); err != nil {
		t.Fatal(err)
	}
	req.PatchDir, req.PatchFiles = "", files
	return req
}

// partFiles is a patch's files in memory as a seekparquet.Source, by their
// paths. It records the paths asked of it, in order. fail, when it is not
// nil, is asked before each open and gives an error to return from it, or
// one for the reads of the file it opens.
type partFiles struct {
	files  map[string][]byte
	fail   func() (open, read error)
	opened []string
}

func (p *partFiles) Open(_ context.Context, name string) (seekparquet.SourceFile, error) {
	p.opened = append(p.opened, name)
	var open, read error
	if p.fail != nil {
		open, read = p.fail()
	}
	b, ok := p.files[name]
	switch {
	case open != nil:
		return nil, open
	case !ok:
		return nil, &fs.PathError{Op: "open", Path: name, Err: fs.ErrNotExist}
	}
	return partFile{bytes.NewReader(b), read}, nil
}

// partFile is a file of partFiles, whose reads fail with err when it is
// not nil.
type partFile struct {
	*bytes.Reader
	err error
}

func (f partFile) ReadAt(b []byte, off int64) (int, error) {
	if f.err != nil {
		return 0, f.err
	}
	return f.Reader.ReadAt(b, off)
}

func (partFile) Close() error { return nil }

// TestPatchBucketMatchesFreshListing: a refresh of a bucket's prefix made
// in two halves writes a version that answers every view read as a fresh
// listing of the changed bucket does, an emptied prefix included.
func TestPatchBucketMatchesFreshListing(t *testing.T) {
	noCredentials(t)
	p := providers[0]
	for _, tc := range []struct {
		name   string
		change func(t *testing.T, s state)
		prefix string
		absent bool
	}{
		{"objects added, deleted and overwritten", func(t *testing.T, s state) {
			s.put("GLACIER", 1000, "a/b/1")
			s.del(t, "a/b/2")
			s.put("STANDARD_IA", 0, "a/b/new")
		}, "a/b/", false},
		{"a prefix emptied", func(t *testing.T, s state) { s.del(t, "gone/1", "gone/2") }, "gone/", true},
	} {
		t.Run(tc.name, func(t *testing.T) {
			s, changed := baseState(), baseState()
			tc.change(t, changed)
			keys := stateKeys(s, changed)
			b := serveBucket(t, s)
			ds := listBucket(t, p, b)
			first := initialDigest(t, ds)

			b.set(t, changed)
			read, res := patched(t, openBucket(t, p, b), ds, first, tc.prefix)
			if read.Absent != tc.absent {
				t.Errorf("Absent %v, want %v", read.Absent, tc.absent)
			}
			fresh := listBucket(t, p, b)
			want := objectReads(t, openVersion(t, fresh, initialDigest(t, fresh)), keys, probePrefixes)
			compareReads(t, "the patched version", objectReads(t, openVersion(t, ds, res.ManifestSHA256), keys, probePrefixes), want)
		})
	}
}

// TestApplyPatchRefusesVersions: a patch applied to a listing of versions
// is ErrIncompatibleDataset, as Prepare refuses a refresh of it, though it
// has no part whose rows a reader of the listing would refuse: a read of
// current objects proves no version absent. Nothing is written.
func TestApplyPatchRefusesVersions(t *testing.T) {
	noCredentials(t)
	p := providers[0]
	s, changed := baseState(), baseState()
	changed.del(t, "gone/1", "gone/2")
	b := serveBucket(t, s)
	ds := listBucket(t, p, b)
	first := initialDigest(t, ds)
	b.set(t, changed)
	patch, _, dir := readPatch(t, openBucket(t, p, b), ds, first, "gone/")

	editSchemaID(t, ds, string(reader.S3VersionsV1))
	versions := initialDigest(t, ds)
	patch.BaseManifestSHA256 = versions
	if _, err := refresh.ApplyPatch(context.Background(), applyRequest(ds, versions, patch, dir)); !errors.Is(err, refresh.ErrIncompatibleDataset) {
		t.Fatalf("ApplyPatch to a listing of versions: %v, want ErrIncompatibleDataset", err)
	}
	assertNothingStaged(t, ds)
	if err := refresh.CheckPatchBase(baseManifest(t, ds, versions), patch.Prefix); !errors.Is(err, refresh.ErrIncompatibleDataset) {
		t.Fatalf("CheckPatchBase of a listing of versions: %v, want ErrIncompatibleDataset", err)
	}
}

// TestApplyPatchBoundsPrefix: a patch whose prefix is longer than a key a
// manifest holds (reader.ManifestKeyBytes) is ErrInvalidPatch before the
// ranges its prefix replaces are made: for a local tree, a key of every
// directory above it, whose bytes grow as the square of its depth.
func TestApplyPatchBoundsPrefix(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	first := initialDigest(t, ds)
	p, _, dir := readPatch(t, openSource(t, root), ds, first, "f/")

	p.Prefix = []byte(strings.Repeat("d/", 5000))
	var before, after runtime.MemStats
	runtime.ReadMemStats(&before)
	_, err := refresh.ApplyPatch(context.Background(), applyRequest(ds, first, p, dir))
	runtime.ReadMemStats(&after)
	if !errors.Is(err, refresh.ErrInvalidPatch) {
		t.Fatalf("ApplyPatch: %v, want ErrInvalidPatch", err)
	}
	if n := after.TotalAlloc - before.TotalAlloc; n > 16<<20 {
		t.Fatalf("ApplyPatch allocated %d bytes to refuse the prefix", n)
	}
}

// TestApplyPatchRefusesUnrecordedColumns: a patch applied to a listing
// whose manifest does not record what it collected as a read where the
// source is reads it (live.ErrNotAsListed), on any machine, is
// ErrIncompatibleDataset, as Prepare refuses a refresh of it: an object
// store's listing with no list of columns or with a metadata tier, a
// local one with no list of columns or a tier no reader reads. Its rows
// could lack columns the listing holds. Nothing is written.
func TestApplyPatchRefusesUnrecordedColumns(t *testing.T) {
	noCredentials(t)
	p := providers[0]
	s, changed := baseState(), baseState()
	changed.del(t, "gone/1", "gone/2")
	b := serveBucket(t, s)
	bucket := listBucket(t, p, b)
	b.set(t, changed)
	bucketPatch, _, bucketDir := readPatch(t, openBucket(t, p, b), bucket, initialDigest(t, bucket), "gone/")

	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	tree := listTree(t, root)
	treePatch, _, treeDir := readPatch(t, openSource(t, root), tree, initialDigest(t, tree), "f/")

	for _, tc := range []struct {
		name      string
		ds        string
		patch     refresh.Patch
		dir       string
		collected func(map[string]any)
	}{
		{"an object store's, no list of columns", bucket, bucketPatch, bucketDir, func(c map[string]any) { delete(c, "columns") }},
		{"an object store's, a metadata tier", bucket, bucketPatch, bucketDir, func(c map[string]any) { c["metadata"] = "stat" }},
		{"a local one's, no list of columns", tree, treePatch, treeDir, func(c map[string]any) { delete(c, "columns") }},
		{"a local one's, a tier no reader reads", tree, treePatch, treeDir, func(c map[string]any) { c["metadata"] = "all" }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := filepath.Join(t.TempDir(), "ds")
			if err := os.CopyFS(ds, os.DirFS(tc.ds)); err != nil {
				t.Fatal(err)
			}
			editSwath(t, ds, func(swath map[string]any) { tc.collected(swath["collected"].(map[string]any)) })
			edited := initialDigest(t, ds)
			opened, err := reader.OpenDirSnapshot(context.Background(), ds, edited, seekparquet.OpenOptions{})
			if err != nil {
				t.Fatalf("the edited listing does not open: %v", err)
			}
			if err := opened.Close(); err != nil {
				t.Fatal(err)
			}
			p := tc.patch
			p.BaseManifestSHA256 = edited
			if _, err := refresh.ApplyPatch(context.Background(), applyRequest(ds, edited, p, tc.dir)); !errors.Is(err, refresh.ErrIncompatibleDataset) {
				t.Fatalf("ApplyPatch: %v, want ErrIncompatibleDataset", err)
			}
			assertNothingStaged(t, ds)
			if err := refresh.CheckPatchBase(baseManifest(t, ds, edited), p.Prefix); !errors.Is(err, refresh.ErrIncompatibleDataset) {
				t.Fatalf("CheckPatchBase: %v, want ErrIncompatibleDataset", err)
			}
		})
	}
}

// editSwath changes extensions.swath of the manifest.json of ds by edit.
func editSwath(t *testing.T, ds string, edit func(map[string]any)) {
	t.Helper()
	path := filepath.Join(ds, seekparquet.ManifestName)
	raw, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	m, err := seekparquet.ParseManifest(raw, seekparquet.Limits{})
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
	if raw, err = seekparquet.MarshalManifest(m); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(path, raw, 0o644); err != nil {
		t.Fatal(err)
	}
}
