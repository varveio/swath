// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package refresh_test

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/command"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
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
// directory, as another machine would, and returns the patch as JSON
// carries it, and the directory.
func readPatch(t *testing.T, src *source.Source, ds, base, prefix string) (refresh.Patch, string) {
	t.Helper()
	dir := t.TempDir()
	p, err := refresh.ReadPatch(context.Background(), refresh.PatchRequest{Source: src, BaseManifest: baseManifest(t, ds, base), Dir: dir, Prefix: []byte(prefix), Workers: 8})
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
	return carried, dir
}

// patched refreshes prefix of the listing in ds at base in two halves,
// ReadPatch and ApplyPatch, the patch carried as JSON, and fails the test
// on error.
func patched(t *testing.T, src *source.Source, ds, base, prefix string) refresh.Result {
	t.Helper()
	p, dir := readPatch(t, src, ds, base, prefix)
	res, err := refresh.ApplyPatch(context.Background(), applyRequest(ds, base, p, dir))
	if err != nil {
		t.Fatalf("ApplyPatch %s: %v", prefix, err)
	}
	return res
}

// applyRequest asks ApplyPatch to apply p, its parts in dir, to the
// version base of the listing in ds.
func applyRequest(ds, base string, p refresh.Patch, dir string) refresh.ApplyRequest {
	now := time.Now()
	return refresh.ApplyRequest{DatasetDir: ds, BaseManifestSHA256: base, Patch: p, PatchDir: dir, NotBefore: now.Add(-time.Hour), NotAfter: now.Add(time.Minute)}
}

// TestPatchMatchesPrepare: a refresh made in two halves, the patch carried
// as JSON from the directory it was read into, writes a version that
// answers every view read as the version Prepare writes of the same change
// does, and as a fresh listing of the changed tree does, and replaces the
// same ranges.
func TestPatchMatchesPrepare(t *testing.T) {
	for _, tc := range []struct {
		name      string
		change    func(t *testing.T, root string)
		refreshes []string
	}{
		{"file added", func(t *testing.T, root string) { mk(t, root, "f/new") }, []string{"f/"}},
		{"file deleted", func(t *testing.T, root string) { rm(t, root, "f/x") }, []string{"f/"}},
		{"directory deleted", func(t *testing.T, root string) { rm(t, root, "f") }, []string{"f/"}},
		{"nested directory deleted", func(t *testing.T, root string) { rm(t, root, "a/b/d") }, []string{"a/b/d/"}},
		{"new directory under an existing parent", func(t *testing.T, root string) { mk(t, root, "a/n/", "a/n/q") }, []string{"a/n/"}},
		{"a/b/ then a/", func(t *testing.T, root string) { rm(t, root, "a/b/c"); mk(t, root, "a/b/c2", "a/e2") }, []string{"a/b/", "a/"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "tree")
			mk(t, root, baseTree...)
			ds := listTree(t, root)
			twin := filepath.Join(t.TempDir(), "twin")
			if err := os.CopyFS(twin, os.DirFS(ds)); err != nil {
				t.Fatal(err)
			}
			first := initialDigest(t, ds)

			tc.change(t, root)
			settle(t, root)
			src := openSource(t, root)
			version, twinVersion := first, first
			var res, twinRes refresh.Result
			for _, prefix := range tc.refreshes {
				res = patched(t, src, ds, version, prefix)
				twinRes = prepare(t, src, twin, twinVersion, prefix)
				version, twinVersion = res.ManifestSHA256, twinRes.ManifestSHA256
			}

			fresh := listTree(t, root)
			want := reads(t, openVersion(t, fresh, initialDigest(t, fresh)), root)
			compareReads(t, "the patched version", reads(t, openVersion(t, ds, version), root), want)
			compareReads(t, "Prepare's version", reads(t, openVersion(t, twin, twinVersion), root), want)
			if got, want := rangeKeys(res.Replaced), rangeKeys(twinRes.Replaced); strings.Join(got, " ") != strings.Join(want, " ") {
				t.Fatalf("the patch replaced %q, Prepare %q", got, want)
			}
			if got, want := rangeKeys(openDataset(t, ds, version).Metadata().RefreshedRanges), rangeKeys(openDataset(t, twin, twinVersion).Metadata().RefreshedRanges); strings.Join(got, " ") != strings.Join(want, " ") {
				t.Fatalf("the patched version records %q, Prepare's %q", got, want)
			}
			if res.Summary.Entries != twinRes.Summary.Entries || res.Absent != twinRes.Absent || !res.Summary.Complete {
				t.Fatalf("the patch's summary %+v absent %v, Prepare's %+v absent %v", res.Summary, res.Absent, twinRes.Summary, twinRes.Absent)
			}
		})
	}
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
			res := patched(t, openBucket(t, p, b), ds, first, tc.prefix)
			if res.Absent != tc.absent {
				t.Errorf("Absent %v, want %v", res.Absent, tc.absent)
			}
			fresh := listBucket(t, p, b)
			want := objectReads(t, openVersion(t, fresh, initialDigest(t, fresh)), keys, probePrefixes)
			compareReads(t, "the patched version", objectReads(t, openVersion(t, ds, res.ManifestSHA256), keys, probePrefixes), want)
		})
	}
}

// TestApplyPatchRefuses: a patch for another snapshot, with a part whose
// bytes are not its digest's, named twice or missing, with ranges a read
// of its prefix does not replace, dated backwards or recording a place
// above the prefix, or with rows of another prefix, is ErrInvalidPatch,
// and leaves no file in the listing's directory: no version, no part and
// no temporary file.
func TestApplyPatchRefuses(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	first := initialDigest(t, ds)
	mk(t, root, "f/new")
	src := openSource(t, root)
	other, otherDir := readPatch(t, src, ds, first, "a/b/")

	for _, tc := range []struct {
		name   string
		tamper func(t *testing.T, p *refresh.Patch, dir string)
	}{
		{"another snapshot", func(t *testing.T, p *refresh.Patch, _ string) {
			p.BaseManifestSHA256 = strings.Repeat("0", 64)
		}},
		{"a part with other bytes", func(t *testing.T, p *refresh.Patch, dir string) {
			name := filepath.Join(dir, filepath.FromSlash(p.Parts[len(p.Parts)-1].Path))
			b, err := os.ReadFile(name)
			if err != nil {
				t.Fatal(err)
			}
			b[len(b)/2] ^= 1
			if err := os.WriteFile(name, b, 0o644); err != nil {
				t.Fatal(err)
			}
		}},
		{"a part named twice", func(t *testing.T, p *refresh.Patch, _ string) {
			p.Parts = append(p.Parts, p.Parts[0])
		}},
		{"a part missing", func(t *testing.T, p *refresh.Patch, dir string) {
			if err := os.Remove(filepath.Join(dir, filepath.FromSlash(p.Parts[0].Path))); err != nil {
				t.Fatal(err)
			}
		}},
		{"a part named otherwise", func(t *testing.T, p *refresh.Patch, _ string) {
			p.Parts[0].Path = "data/" + p.Parts[0].SHA256 + ".parquet"
		}},
		{"a range a read of the prefix does not replace", func(t *testing.T, p *refresh.Patch, _ string) {
			p.Ranges[len(p.Ranges)-1].EndKey = []byte("z")
		}},
		{"a range left out", func(t *testing.T, p *refresh.Patch, _ string) {
			p.Ranges = p.Ranges[1:]
		}},
		{"another prefix", func(t *testing.T, p *refresh.Patch, _ string) {
			p.Prefix = []byte("g/")
		}},
		{"a range dated backwards", func(t *testing.T, p *refresh.Patch, _ string) {
			r := &p.Ranges[len(p.Ranges)-1]
			r.ListingStartedAt = r.ListingFinishedAt.Add(time.Hour)
		}},
		{"a place recorded where the read did not walk", func(t *testing.T, p *refresh.Patch, _ string) {
			p.Ranges[0].Unread = []reader.Unread{{Key: p.Ranges[0].StartKey, Reason: reader.UnreadIOError}}
		}},
		{"a place outside its range", func(t *testing.T, p *refresh.Patch, _ string) {
			walked(p).Unread = []reader.Unread{{Key: []byte("zz"), Reason: reader.UnreadIOError}}
		}},
		{"a place without a key", func(t *testing.T, p *refresh.Patch, _ string) {
			walked(p).Unread = []reader.Unread{{Reason: reader.UnreadIOError}}
		}},
		{"places out of key order", func(t *testing.T, p *refresh.Patch, _ string) {
			walked(p).Unread = []reader.Unread{{Key: []byte("f/x"), Reason: reader.UnreadIOError}, {Key: []byte("f/sub/"), Reason: reader.UnreadIOError}}
		}},
		{"a place twice", func(t *testing.T, p *refresh.Patch, _ string) {
			walked(p).Unread = []reader.Unread{{Key: []byte("f/x"), Reason: reader.UnreadIOError}, {Key: []byte("f/x"), Reason: reader.UnreadIOError}}
		}},
		{"places beside unread_truncated", func(t *testing.T, p *refresh.Patch, _ string) {
			r := walked(p)
			r.Unread, r.UnreadTruncated = []reader.Unread{{Key: []byte("f/x"), Reason: reader.UnreadIOError}}, true
		}},
		{"a negative count of places", func(t *testing.T, p *refresh.Patch, _ string) {
			r, n := walked(p), int64(-1)
			r.UnreadTruncated, r.Unreadable = true, &n
		}},
		{"a count of places without unread_truncated", func(t *testing.T, p *refresh.Patch, _ string) {
			n := int64(0)
			walked(p).Unreadable = &n
		}},
		{"rows of another prefix", func(t *testing.T, p *refresh.Patch, dir string) {
			for _, part := range other.Parts {
				copyFile(t, filepath.Join(otherDir, filepath.FromSlash(part.Path)), filepath.Join(dir, filepath.FromSlash(part.Path)))
			}
			p.Parts = other.Parts
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			p, dir := readPatch(t, src, ds, first, "f/")
			tc.tamper(t, &p, dir)
			_, err := refresh.ApplyPatch(context.Background(), applyRequest(ds, first, p, dir))
			if !errors.Is(err, refresh.ErrInvalidPatch) {
				t.Fatalf("ApplyPatch: %v, want ErrInvalidPatch", err)
			}
			assertNothingStaged(t, ds)
		})
	}
}

// walked is the last range of p, the walked range's.
func walked(p *refresh.Patch) *reader.RefreshedRange {
	return &p.Ranges[len(p.Ranges)-1]
}

// TestApplyPatchRefusesFilteredListing: a patch applied to a listing a
// filter left keys out of is ErrIncompatibleDataset, as Prepare refuses a
// refresh of it: a read where the source is would refuse it too, and its
// rows would replace keys the listing never held. Nothing is written.
func TestApplyPatchRefusesFilteredListing(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	whole := listTree(t, root)
	src := openSource(t, root)
	p, dir := readPatch(t, src, whole, initialDigest(t, whole), "f/")

	for _, tc := range []struct {
		name string
		opt  func(*command.ListOptions)
	}{
		{"--exclude", func(o *command.ListOptions) { o.Exclude = []string{"*.txt"} }},
		{"--no-dirs", func(o *command.ListOptions) { o.NoDirs = true }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := listTree(t, root, tc.opt)
			first := initialDigest(t, ds)
			p := p
			p.BaseManifestSHA256 = first
			_, err := refresh.ApplyPatch(context.Background(), applyRequest(ds, first, p, dir))
			if !errors.Is(err, refresh.ErrIncompatibleDataset) {
				t.Fatalf("ApplyPatch: %v, want ErrIncompatibleDataset", err)
			}
			assertNothingStaged(t, ds)
		})
	}
}

// TestApplyPatchBoundsWindows: the window of each range a patch replaces
// is recorded within the bounds the request gives, by the clock of the
// machine that applies it, however the patch dates it; and a request
// without them is listing.ErrInvalidRequest.
func TestApplyPatchBoundsWindows(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	first := initialDigest(t, ds)
	mk(t, root, "a/b/new")
	src := openSource(t, root)

	p, dir := readPatch(t, src, ds, first, "a/b/")
	past, future := time.Date(1970, 1, 1, 0, 0, 0, 0, time.UTC), time.Date(9999, 1, 1, 0, 0, 0, 0, time.UTC)
	for i := range p.Ranges {
		p.Ranges[i].ListingStartedAt, p.Ranges[i].ListingFinishedAt = past, future
	}

	req := applyRequest(ds, first, p, dir)
	req.NotBefore, req.NotAfter = time.Time{}, time.Time{}
	if _, err := refresh.ApplyPatch(context.Background(), req); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Fatalf("ApplyPatch without bounds: %v, want listing.ErrInvalidRequest", err)
	}

	req = applyRequest(ds, first, p, dir)
	res, err := refresh.ApplyPatch(context.Background(), req)
	if err != nil {
		t.Fatal(err)
	}
	recorded := openDataset(t, ds, res.ManifestSHA256).Metadata().RefreshedRanges
	for _, r := range append(res.Replaced, recorded...) {
		if r.ListingStartedAt.Before(req.NotBefore.Truncate(time.Microsecond)) || r.ListingFinishedAt.After(req.NotAfter) {
			t.Errorf("the range [%q, %q) is dated %s to %s, outside %s to %s", r.StartKey, r.EndKey, r.ListingStartedAt, r.ListingFinishedAt, req.NotBefore, req.NotAfter)
		}
	}
}

// TestApplyPatchLimits: a patch with a part the request's limits do not
// let the reader read, though they read the listing, is ErrInvalidPatch,
// and nothing of it is written.
func TestApplyPatchLimits(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	first := initialDigest(t, ds)
	for i := range 200 {
		mk(t, root, fmt.Sprintf("f/n%03d", i))
	}
	p, dir := readPatch(t, openSource(t, root), ds, first, "f/")

	// The listing's pages hold at most 3 values (listTree), the patch's
	// part a page of 200.
	req := applyRequest(ds, first, p, dir)
	req.Limits = seekparquet.Limits{PageValues: 100}
	_, err := refresh.ApplyPatch(context.Background(), req)
	if !errors.Is(err, refresh.ErrInvalidPatch) {
		t.Fatalf("ApplyPatch past its limits: %v, want ErrInvalidPatch", err)
	}
	assertNothingStaged(t, ds)
}

// copyFile copies the file at from to a new file at to.
func copyFile(t *testing.T, from, to string) {
	t.Helper()
	b, err := os.ReadFile(from)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(to, b, 0o644); err != nil {
		t.Fatal(err)
	}
}
