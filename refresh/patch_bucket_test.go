// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh_test

import (
	"context"
	"encoding/json"
	"os"
	"path/filepath"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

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
	p, read, dir := readPatch(t, src, ds, base, prefix, opts...)
	applied, err := refresh.ApplyPatch(context.Background(), applyRequest(ds, base, p, dir))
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
