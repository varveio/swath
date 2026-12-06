// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package refresh_test

import (
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/command"
	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/refresh"
)

// TestPrepareMatchesFreshListing: after each change to the tree and the
// refreshes that cover it, every view read of the new version (each key's
// Lookup, every level's pages, a walk and a summary of every directory)
// answers what a fresh listing of the changed tree answers; the version
// the refreshes started from still answers what the first listing did.
func TestPrepareMatchesFreshListing(t *testing.T) {
	for _, tc := range []struct {
		name      string
		change    func(t *testing.T, root string)
		refreshes []string
	}{
		{"file added", func(t *testing.T, root string) { mk(t, root, "f/new") }, []string{"f/"}},
		{"file deleted", func(t *testing.T, root string) { rm(t, root, "f/x") }, []string{"f/"}},
		{"file renamed", func(t *testing.T, root string) { mv(t, root, "f/x", "f/sub/x2") }, []string{"f/"}},
		{"directory emptied", func(t *testing.T, root string) { rm(t, root, "f/sub/y") }, []string{"f/sub/"}},
		{"directory deleted", func(t *testing.T, root string) { rm(t, root, "f") }, []string{"f/"}},
		{"nested directory deleted", func(t *testing.T, root string) { rm(t, root, "a/b/d") }, []string{"a/b/d/"}},
		{"new directory under an existing parent", func(t *testing.T, root string) { mk(t, root, "a/n/", "a/n/q") }, []string{"a/n/"}},
		{"file replaced by a directory", func(t *testing.T, root string) { rm(t, root, "g"); mk(t, root, "g/", "g/in") }, []string{"g/"}},
		{"file replaced by a directory above the refreshed one", func(t *testing.T, root string) { rm(t, root, "m"); mk(t, root, "m/", "m/n/", "m/n/o") },
			[]string{"m/n/"}},
		{"directory replaced by a file", func(t *testing.T, root string) { rm(t, root, "p/h"); mk(t, root, "p/h") }, []string{"p/"}},
		{"a/b/ then a/", func(t *testing.T, root string) { rm(t, root, "a/b/c"); mk(t, root, "a/b/c2", "a/e2") }, []string{"a/b/", "a/"}},
		{"the same directory twice", func(t *testing.T, root string) { mk(t, root, "f/new") }, []string{"f/", "f/"}},
		// Access times in the future do not move when the first walk reads
		// the directory, so the second walk reads what the first did: the
		// same part, which the version it builds on already names.
		{"the same directory twice, unchanged between", func(t *testing.T, root string) {
			mk(t, root, "a/b/d/new")
			futureAccess(t, root, "a/b/d", "a/b/d/e", "a/b/d/new")
		}, []string{"a/b/d/", "a/b/d/"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "tree")
			mk(t, root, baseTree...)
			ds := listTree(t, root)
			first := initialDigest(t, ds)
			before := reads(t, openVersion(t, ds, first), root)

			tc.change(t, root)
			src := openSource(t, root)
			version := first
			for _, prefix := range tc.refreshes {
				version = prepare(t, src, ds, version, prefix).ManifestSHA256
			}

			fresh := listTree(t, root)
			want := reads(t, openVersion(t, fresh, initialDigest(t, fresh)), root)
			compareReads(t, "the refreshed version", reads(t, openVersion(t, ds, version), root), want)
			compareReads(t, "the first version", reads(t, openVersion(t, ds, first), root), before)

			if m := openDataset(t, ds, version).Metadata(); m.CommittedObjectBytes != nil || m.InitialManifestSHA256 == nil || *m.InitialManifestSHA256 != first || len(m.RefreshedRanges) == 0 {
				t.Fatalf("refreshed metadata: committed %v, initial %v, refreshed %d", m.CommittedObjectBytes, m.InitialManifestSHA256, len(m.RefreshedRanges))
			}
		})
	}
}

// TestRefreshedRanges: the extension records each replaced key range in
// key order, the directories above the walked one restated without the
// caller naming them; a later refresh replaces what it covers of an
// earlier one; the initial digest is manifest.json's and is carried
// forward; published_at is the Result's, written_by is set, other members
// are kept; the manifest is named by its bytes.
func TestRefreshedRanges(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	src := openSource(t, root)

	// A base written by another build: the refresh names its own.
	editManifest(t, ds, func(ext map[string]any) {
		ext["written_by"] = map[string]any{"tool": "swath", "version": "0.0.1-seeded"}
	})
	first := initialDigest(t, ds)

	r1 := prepare(t, src, ds, first, "a/b/")
	r2 := prepare(t, src, ds, r1.ManifestSHA256, "a/")
	m1, m2 := openDataset(t, ds, r1.ManifestSHA256).Metadata(), openDataset(t, ds, r2.ManifestSHA256).Metadata()

	want1 := []string{`"a"`, `"a\x00"`, `"a/"`, `"a/\x00"`, `"a/b"`, `"a/b\x00"`, `"a/b/"`, `"a/b0"`}
	if got := rangeKeys(m1.RefreshedRanges); !slices.Equal(got, want1) {
		t.Fatalf("first refresh's ranges %q, want %q", got, want1)
	}
	// A call returns the ranges it replaced as its manifest records them:
	// the first refresh's are all the manifest holds.
	if !slices.EqualFunc(r1.Replaced, m1.RefreshedRanges, func(a, b reader.RefreshedRange) bool {
		return string(a.StartKey) == string(b.StartKey) && string(a.EndKey) == string(b.EndKey) &&
			a.ListingStartedAt.Equal(b.ListingStartedAt) && a.ListingFinishedAt.Equal(b.ListingFinishedAt)
	}) {
		t.Fatalf("the first refresh returned %+v, its manifest records %+v", r1.Replaced, m1.RefreshedRanges)
	}
	want2 := []string{`"a"`, `"a\x00"`, `"a/"`, `"a0"`}
	if got := rangeKeys(r2.Replaced); !slices.Equal(got, want2) {
		t.Fatalf("the second refresh returned %q, want %q", got, want2)
	}
	if got := rangeKeys(m2.RefreshedRanges); !slices.Equal(got, want2) {
		t.Fatalf("second refresh's ranges %q, want %q", got, want2)
	}
	if !m2.RefreshedRanges[0].ListingStartedAt.After(m1.RefreshedRanges[3].ListingFinishedAt) {
		t.Fatalf("the later refresh kept the earlier window: %v, %v", m2.RefreshedRanges[0], m1.RefreshedRanges[3])
	}
	if *m1.InitialManifestSHA256 != first || *m2.InitialManifestSHA256 != first {
		t.Fatalf("initial %s, %s; want manifest.json's %s", *m1.InitialManifestSHA256, *m2.InitialManifestSHA256, first)
	}
	b, err := os.ReadFile(filepath.Join(ds, "manifests", r2.ManifestSHA256+".json"))
	if err != nil || digest(b) != r2.ManifestSHA256 {
		t.Fatalf("version %s does not name its bytes: %v", r2.ManifestSHA256, err)
	}

	m0 := openDataset(t, ds, first).Metadata()
	if *m2.Source.URI != *m0.Source.URI || *m2.Coverage.ListingStartedAt != *m0.Coverage.ListingStartedAt {
		t.Fatalf("members not carried over: %+v", m2)
	}
	if b := buildinfo.Read(); m2.WrittenBy == nil || m2.WrittenBy.Version == nil || *m2.WrittenBy.Version != b.Version || *m0.WrittenBy.Version == b.Version {
		t.Fatalf("written_by %+v, want this build's %+v in place of the base's %+v", m2.WrittenBy, b, m0.WrittenBy)
	}
	if m2.PublishedAt == nil || !m2.PublishedAt.Equal(r2.PublishedAt) || r2.PublishedAt.Location() != time.UTC || r2.PublishedAt.Nanosecond()%1000 != 0 {
		t.Fatalf("published_at %v, the Result's %v (want it exactly, UTC, in microseconds)", m2.PublishedAt, r2.PublishedAt)
	}
}

// TestAncestorDatedByItsLookup: a directory above the walked one is dated
// by its own read on the walk's descent, inside the walk's window and not
// the walk's window itself.
func TestAncestorDatedByItsLookup(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	src := openSource(t, root)

	res := prepare(t, src, ds, initialDigest(t, ds), "a/b/d/")
	walkStarted, walkFinished := res.Summary.Evidence.Started.UTC().Truncate(time.Microsecond), res.Summary.Evidence.Finished.UTC().Truncate(time.Microsecond)
	m := openDataset(t, ds, res.ManifestSHA256).Metadata()
	for _, r := range m.RefreshedRanges {
		walked := strings.HasPrefix(string(r.StartKey), "a/b/d")
		own := !r.ListingStartedAt.Before(walkStarted) && !r.ListingFinishedAt.After(walkFinished) &&
			!(r.ListingStartedAt.Equal(walkStarted) && r.ListingFinishedAt.Equal(walkFinished))
		switch {
		case walked && (!r.ListingStartedAt.Equal(walkStarted) || !r.ListingFinishedAt.Equal(walkFinished)):
			t.Errorf("range %q: %v to %v, want the walk's %v to %v", r.StartKey, r.ListingStartedAt, r.ListingFinishedAt, walkStarted, walkFinished)
		case !walked && !own:
			t.Errorf("range %q of a directory above: %v to %v, want its own read's window, inside the walk's %v to %v",
				r.StartKey, r.ListingStartedAt, r.ListingFinishedAt, walkStarted, walkFinished)
		}
	}
}

// TestEvidence: an answer is dated by the oldest window among the
// listing's and the refreshed ranges it reads; a directory found absent is
// dated proof of absence; a page token issued before a refresh continues
// after it, and one of another dataset is refused.
func TestEvidence(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	for i := range 6 {
		mk(t, root, fmt.Sprintf("f/sub/n%d", i))
	}
	ds := listTree(t, root)
	src := openSource(t, root)
	first := initialDigest(t, ds)
	listed := openVersion(t, ds, first)

	// A page token of the first version, issued before any refresh.
	page, err := listed.Page(ctx, listing.PageRequest{Prefix: []byte("f/sub/"), Limit: 3})
	if err != nil || page.Next == "" {
		t.Fatalf("first page %+v, %v", page, err)
	}

	rm(t, root, "a/b/d")
	r1 := prepare(t, src, ds, first, "f/sub/")
	r2 := prepare(t, src, ds, r1.ManifestSHA256, "a/b/d/")
	if !r2.Absent {
		t.Fatal("the refresh of a deleted directory is not Absent")
	}
	inv := openVersion(t, ds, r2.ManifestSHA256)
	m := openDataset(t, ds, r2.ManifestSHA256).Metadata()
	window := func(key string) (time.Time, time.Time) {
		for _, r := range m.RefreshedRanges {
			if string(r.StartKey) == key {
				return r.ListingStartedAt, r.ListingFinishedAt
			}
		}
		t.Fatalf("no refreshed range starts at %q", key)
		return time.Time{}, time.Time{}
	}
	listingStarted, listingFinished := *m.Coverage.ListingStartedAt, *m.Coverage.ListingFinishedAt
	subStarted, subFinished := window("f/sub/")
	goneStarted, goneFinished := window("a/b/d/")
	if !listingFinished.Before(subStarted) || !subFinished.Before(goneStarted) {
		t.Fatalf("windows out of order: %v, %v, %v", listingFinished, subStarted, goneStarted)
	}

	check := func(what string, e listing.Evidence, started, finished time.Time) {
		t.Helper()
		if e.Started == nil || e.Finished == nil || !e.Started.Equal(started) || !e.Finished.Equal(finished) {
			t.Errorf("%s: evidence %v to %v, want %v to %v", what, e.Started, e.Finished, started, finished)
		}
	}
	lookup := func(key string) listing.LookupResult {
		t.Helper()
		r, err := inv.Lookup(ctx, []byte(key))
		if err != nil {
			t.Fatal(err)
		}
		return r
	}
	r := lookup("f/sub/n1")
	check("a key in one refreshed range", r.Evidence, subStarted, subFinished)
	r = lookup("a/b/d/e")
	if r.State != listing.LookupAbsent {
		t.Fatalf("a/b/d/e: %v, want absent", r.State)
	}
	check("a key in a range found empty", r.Evidence, goneStarted, goneFinished)
	check("a key of the listing", lookup("f.txt").Evidence, listingStarted, listingFinished)

	walk, err := inv.Walk(ctx, listing.WalkRequest{Prefix: []byte("f/sub/")}, func(listing.WalkBatch) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	check("a walk inside one range", walk.Evidence, subStarted, subFinished)
	walk, err = inv.Walk(ctx, listing.WalkRequest{Prefix: []byte("f/")}, func(listing.WalkBatch) error { return nil })
	if err != nil {
		t.Fatal(err)
	}
	check("a walk over a range and the listing", walk.Evidence, listingStarted, listingFinished)
	_, e, err := inv.Summarize(ctx, []listing.Target{{Key: []byte("f/sub/"), Subtree: true}, {Key: []byte("a/b/d/"), Subtree: true}}, listing.SummaryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	check("a summary over two ranges", e, subStarted, subFinished)

	// The token continues at the refreshed version by key.
	next, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte("f/sub/"), Limit: 10, Token: page.Next})
	if err != nil {
		t.Fatalf("a token issued before the refresh: %v", err)
	}
	if got := keysOf(next.Entries); !slices.Equal(got, []string{"f/sub/n3", "f/sub/n4", "f/sub/n5", "f/sub/y"}) {
		t.Fatalf("the token continued with %q", got)
	}
	check("a page inside one range", next.Evidence, subStarted, subFinished)

	other := listTree(t, root)
	if _, err := openVersion(t, other, initialDigest(t, other)).Page(ctx, listing.PageRequest{Prefix: []byte("f/sub/"), Limit: 3, Token: page.Next}); !errors.Is(err, listing.ErrInvalidToken) {
		t.Fatalf("a token of another dataset: %v, want ErrInvalidToken", err)
	}
}

// TestEmitAndAbsent: Emit receives every batch of the walk, whose entries
// are the rows the new version holds under the prefix, an empty directory
// included; a directory found absent below another leaves its keys empty
// and restates the one above it; one found absent at the top writes no
// part.
func TestEmitAndAbsent(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	mk(t, root, "empty/", "a/b/d/link-dir/")
	if err := os.Symlink("../c", filepath.Join(root, "a/b/d/l")); err != nil {
		t.Fatal(err)
	}
	if err := os.Link(filepath.Join(root, "a/b/c"), filepath.Join(root, "a/b/d/hard")); err != nil {
		t.Fatal(err)
	}
	ds := listTree(t, root)
	src := openSource(t, root)
	first := initialDigest(t, ds)

	for _, prefix := range []string{"a/b/d/", "empty/"} {
		var emitted []string
		res, err := refresh.Prepare(ctx, refresh.Request{
			Source: src, DatasetDir: ds, BaseManifestSHA256: first, Prefix: []byte(prefix), Workers: 4,
			Emit: func(b listing.WalkBatch) error {
				for _, e := range b.Entries {
					if e.Kind == listing.KindSymlink {
						target, err := os.Readlink(filepath.Join(root, string(e.Key)))
						if err != nil {
							return err
						}
						e.LinkTarget = []byte(target)
					}
					emitted = append(emitted, describe(e))
				}
				return nil
			},
		})
		if err != nil || res.Absent || res.Summary.Entries != int64(len(emitted)) {
			t.Fatalf("%s: %+v, %v; %d entries emitted", prefix, res, err, len(emitted))
		}
		slices.Sort(emitted)
		if got := walkRows(t, openVersion(t, ds, res.ManifestSHA256), prefix); !slices.Equal(got, emitted) {
			t.Fatalf("%s: the version's rows:\n%q\nwant the walk's:\n%q", prefix, got, emitted)
		}
	}

	rm(t, root, "f")
	res := prepare(t, src, ds, first, "f/")
	if !res.Absent {
		t.Fatal("the refresh of a deleted directory is not Absent")
	}
	for _, p := range openDataset(t, ds, res.ManifestSHA256).Metadata().Manifest.Files() {
		if strings.HasPrefix(p.Path, "patches/") {
			t.Fatalf("a part for an absent top-level directory: %+v", p)
		}
	}
	if r, err := openVersion(t, ds, res.ManifestSHA256).Lookup(ctx, []byte("f/x")); err != nil || r.State != listing.LookupAbsent {
		t.Fatalf("f/x after its directory was found absent: %+v, %v", r, err)
	}
}

func TestEmitMatchesPartModificationTime(t *testing.T) {
	ctx := t.Context()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, "f/file")
	ds := listTree(t, root)
	src := openSource(t, root)
	first := initialDigest(t, ds)

	keys := []string{"f/", "f/file"}
	when := time.Unix(1_700_000_000, 123456700).UTC()
	for _, key := range keys {
		path := filepath.Join(root, key)
		if err := os.Chtimes(path, when, when); err != nil {
			t.Fatal(err)
		}
		info, err := os.Stat(path)
		if err != nil {
			t.Fatal(err)
		}
		if got := info.ModTime(); got.Nanosecond()%1000 == 0 {
			t.Skipf("%s: filesystem did not retain sub-microsecond mtime: %s", key, got)
		}
	}

	emitted := make(map[string]time.Time)
	res, err := refresh.Prepare(ctx, refresh.Request{
		Source: src, DatasetDir: ds, BaseManifestSHA256: first, Prefix: []byte("f/"),
		Emit: func(batch listing.WalkBatch) error {
			for _, entry := range batch.Entries {
				if entry.LastModified != nil {
					emitted[string(entry.Key)] = *entry.LastModified
				}
			}
			return nil
		},
	})
	if err != nil {
		t.Fatal(err)
	}

	version := openVersion(t, ds, res.ManifestSHA256)
	for _, key := range keys {
		// A directory lookup takes the key without its trailing slash.
		row, err := version.Lookup(ctx, []byte(strings.TrimSuffix(key, "/")))
		if err != nil || row.State != listing.LookupPresent || row.Entry.LastModified == nil {
			t.Fatalf("%s: snapshot lookup = %+v, %v, want a modification time", key, row, err)
		}
		got, ok := emitted[key]
		if !ok || !got.Equal(*row.Entry.LastModified) {
			t.Errorf("%s: Emit time = %s (present: %t), part time = %s", key, got.Format(time.RFC3339Nano), ok, row.Entry.LastModified.Format(time.RFC3339Nano))
		}
	}
}

// TestAncestorMissing: a directory above the walked one that is absent or
// not a directory is ErrIncompleteWalk, and no version is written.
func TestAncestorMissing(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	src := openSource(t, root)
	first := initialDigest(t, ds)

	for _, prefix := range []string{"gone/x/", "a/gone/x/", "g/x/", "a/b/c/x/"} {
		_, err := refresh.Prepare(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: first, Prefix: []byte(prefix)})
		if !errors.Is(err, refresh.ErrIncompleteWalk) {
			t.Errorf("%s: %v, want ErrIncompleteWalk", prefix, err)
		}
	}
	assertNoVersion(t, ds)
}

// TestContentAddressed: the same directory refreshed twice from the same
// base with nothing changed writes the same parts, once, and two versions,
// each call succeeding; so do two calls that run at once, held with a
// barrier until both walk; a file at the part's name with other bytes is
// refused, left as it was, and no version is written.
func TestContentAddressed(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	src := openSource(t, root)
	first := initialDigest(t, ds)

	r1 := prepare(t, src, ds, first, "a/b/")
	r2 := prepare(t, src, ds, first, "a/b/")
	parts := refreshPartsOf(t, ds, r1.ManifestSHA256)
	if p := refreshPartsOf(t, ds, r2.ManifestSHA256); len(parts) != 2 || !slices.Equal(p, parts) {
		t.Fatalf("parts %s and %s for the same rows, want the same two: the directories' own rows, and what lies below", parts, p)
	}
	if names := dirNames(t, filepath.Join(ds, "patches")); len(names) != len(parts) {
		t.Fatalf("patches/ holds %v, want the parts %v alone", names, parts)
	}

	// Two calls at once: each holds its first batch until the other's walk
	// has reached it.
	var arrivals sync.WaitGroup
	arrivals.Add(2)
	both := make(chan struct{})
	go func() {
		arrivals.Wait()
		close(both)
	}()
	barrier := func(listing.WalkBatch) error {
		arrivals.Done()
		select {
		case <-both:
			return nil
		case <-time.After(10 * time.Second):
			return errors.New("the other call never reached the barrier")
		}
	}
	results := make(chan error, 2)
	for range 2 {
		go func() {
			var once bool
			_, err := refresh.Prepare(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: first, Prefix: []byte("p/"),
				Emit: func(b listing.WalkBatch) error {
					if once {
						return nil
					}
					once = true
					return barrier(b)
				}})
			results <- err
		}()
	}
	for range 2 {
		if err := <-results; err != nil {
			t.Fatalf("a concurrent call: %v", err)
		}
	}

	// A file at the part's name with other bytes.
	r3 := prepare(t, src, ds, first, "f/")
	name := filepath.Join(ds, filepath.FromSlash(refreshPartsOf(t, ds, r3.ManifestSHA256)[1]))
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte("other bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	versions := dirNames(t, filepath.Join(ds, "manifests"))
	_, err := refresh.Prepare(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: first, Prefix: []byte("f/")})
	if !errors.Is(err, fs.ErrExist) {
		t.Fatalf("a part's name holding other bytes: %v, want fs.ErrExist", err)
	}
	if b, err := os.ReadFile(name); err != nil || string(b) != "other bytes" {
		t.Fatalf("the file at the part's name changed: %q, %v", b, err)
	}
	if got := dirNames(t, filepath.Join(ds, "manifests")); !slices.Equal(got, versions) {
		t.Fatalf("manifests/ %v after a refused call, was %v", got, versions)
	}
}

// TestNothingVisibleOnFailure: an Emit error and a context cancelled
// during the listing stop the call with no version written, no part
// installed and no temporary file left, the read's summary returned; a
// malformed request is listing.ErrInvalidRequest.
func TestNothingVisibleOnFailure(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	src := openSource(t, root)
	first := initialDigest(t, ds)
	req := func(prefix string, emit func(listing.WalkBatch) error) refresh.Request {
		return refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: first, Prefix: []byte(prefix), Emit: emit}
	}

	stop := errors.New("stop")
	res, err := refresh.Prepare(ctx, req("a/", func(listing.WalkBatch) error { return stop }))
	if !errors.Is(err, stop) || res.ManifestSHA256 != "" || res.Summary.Evidence.Started == nil {
		t.Fatalf("Emit's error: %+v, %v; want it, the read's summary and no version", res, err)
	}
	assertNoVersion(t, ds)
	assertNothingStaged(t, ds)

	// Emit's error once rows have reached the part's encoder: the second
	// batch is the listing's first.
	batches := 0
	res, err = refresh.Prepare(ctx, req("a/", func(listing.WalkBatch) error {
		if batches++; batches == 2 {
			return stop
		}
		return nil
	}))
	if !errors.Is(err, stop) || batches != 2 || res.Summary.Entries != 1 {
		t.Fatalf("Emit's error on the listing's first batch: %+v, %v after %d batches; want it after the directory's own entry", res, err, batches)
	}
	assertNoVersion(t, ds)
	assertNothingStaged(t, ds)

	cancelled, cancel := context.WithCancel(ctx)
	res, err = refresh.Prepare(cancelled, req("a/", func(listing.WalkBatch) error {
		cancel()
		return nil
	}))
	if !errors.Is(err, context.Canceled) || res.ManifestSHA256 != "" {
		t.Fatalf("a context cancelled during the read: %+v, %v; want context.Canceled and no version", res, err)
	}
	assertNoVersion(t, ds)
	assertNothingStaged(t, ds)

	for _, tc := range []struct {
		name string
		edit func(*refresh.Request)
	}{
		{"no source", func(r *refresh.Request) { r.Source = nil }},
		{"no directory", func(r *refresh.Request) { r.DatasetDir = "" }},
		{"a digest in capitals", func(r *refresh.Request) { r.BaseManifestSHA256 = strings.ToUpper(first) }},
		{"the root", func(r *refresh.Request) { r.Prefix = nil }},
		{"a file's key", func(r *refresh.Request) { r.Prefix = []byte("g") }},
		{"a name that is ..", func(r *refresh.Request) { r.Prefix = []byte("a/../f/") }},
		{"a NUL byte", func(r *refresh.Request) { r.Prefix = []byte("a\x00/") }},
		{"negative workers", func(r *refresh.Request) { r.Workers = -1 }},
		{"a negative sort buffer", func(r *refresh.Request) { r.SortBuffer = -1 }},
	} {
		r := req("a/", nil)
		tc.edit(&r)
		if _, err := refresh.Prepare(ctx, r); !errors.Is(err, listing.ErrInvalidRequest) {
			t.Errorf("%s: %v, want listing.ErrInvalidRequest", tc.name, err)
		}
	}
	missing := req("a/", nil)
	missing.BaseManifestSHA256 = strings.Repeat("0", 64)
	if _, err := refresh.Prepare(ctx, missing); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a base version that does not exist: %v, want fs.ErrNotExist", err)
	}
	assertNoVersion(t, ds)
}

// TestRefuses: a listing that is not a local one, whose filters,
// exclusions or recorded columns make a key missing from the walk not a
// deletion, is ErrIncompatibleDataset with nothing written; a listing kept
// to one filesystem is admitted.
func TestRefuses(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	src := openSource(t, root)
	run := func(t *testing.T, ds string) error {
		t.Helper()
		_, err := refresh.Prepare(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds), Prefix: []byte("f/")})
		return err
	}
	refused := func(t *testing.T, ds string) {
		t.Helper()
		if err := run(t, ds); !errors.Is(err, refresh.ErrIncompatibleDataset) {
			t.Fatalf("Prepare: %v, want ErrIncompatibleDataset", err)
		}
		if _, err := os.Stat(filepath.Join(ds, "patches")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a refused call wrote patches: %v", err)
		}
		assertNoVersion(t, ds)
	}

	t.Run("filtered", func(t *testing.T) {
		refused(t, listTree(t, root, func(o *command.ListOptions) { o.Exclude = []string{"*.txt"} }))
	})
	t.Run("no dirs", func(t *testing.T) {
		refused(t, listTree(t, root, func(o *command.ListOptions) { o.NoDirs = true }))
	})
	t.Run("an exclusion inside the directory", func(t *testing.T) {
		// Not the listing's own output, which a refresh leaves out
		// (TestOwnOutputExclusion): an exclusion of no stated cause.
		ds := filepath.Join(root, "f", "out")
		listInto(t, root, ds)
		defer rm(t, root, "f/out")
		editManifest(t, ds, func(ext map[string]any) { delete(ext["coverage"].(map[string]any), "own_output_exclusions") })
		refused(t, ds)
	})
	t.Run("not a local listing", func(t *testing.T) {
		ds := listTree(t, root)
		editManifest(t, ds, func(ext map[string]any) { ext["source"].(map[string]any)["kind"] = "s3" })
		refused(t, ds)
	})
	t.Run("coverage unstated", func(t *testing.T) {
		ds := listTree(t, root)
		editManifest(t, ds, func(ext map[string]any) { delete(ext["coverage"].(map[string]any), "filters") })
		refused(t, ds)
	})
	t.Run("no columns recorded", func(t *testing.T) {
		ds := listTree(t, root)
		editManifest(t, ds, func(ext map[string]any) { delete(ext, "collected") })
		refused(t, ds)
	})
	t.Run("no list of columns", func(t *testing.T) {
		ds := listTree(t, root)
		editManifest(t, ds, func(ext map[string]any) { delete(ext["collected"].(map[string]any), "columns") })
		refused(t, ds)
	})
	t.Run("an exclusion that was not UTF-8", func(t *testing.T) {
		// The manifest spells the excluded "\xff/" as "\ufffd/", which no
		// key of "\xff/" begins with.
		ds := listTree(t, root)
		editManifest(t, ds, func(ext map[string]any) { ext["coverage"].(map[string]any)["exclusions"] = []string{"\ufffd/"} })
		_, err := refresh.Prepare(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds), Prefix: []byte("\xff/")})
		if !errors.Is(err, refresh.ErrIncompatibleDataset) {
			t.Fatalf("Prepare: %v, want ErrIncompatibleDataset", err)
		}
	})
	t.Run("a column a refresh does not read", func(t *testing.T) {
		ds := listTree(t, root)
		editManifest(t, ds, func(ext map[string]any) {
			ext["collected"].(map[string]any)["columns"] = []string{"link_target", "owner_id"}
		})
		refused(t, ds)
	})
	t.Run("the names tier", func(t *testing.T) {
		// A held root is listed at a stat tier: each directory's device.
		refused(t, listTree(t, root, func(o *command.ListOptions) { o.Metadata = "names" }))
	})
	t.Run("the links tier", func(t *testing.T) {
		ds := listTree(t, root)
		editManifest(t, ds, func(ext map[string]any) { ext["collected"].(map[string]any)["metadata"] = "links" })
		refused(t, ds)
	})
	t.Run("a scope that is not the whole root", func(t *testing.T) {
		// Even an empty scope prefix: the keys need not be the paths.
		ds := listTree(t, root)
		editManifest(t, ds, func(ext map[string]any) { ext["scope"] = map[string]any{"kind": "prefix", "prefix": ""} })
		refused(t, ds)
	})
	t.Run("another root", func(t *testing.T) {
		other := filepath.Join(t.TempDir(), "other")
		mk(t, other, "g")
		ds := listTree(t, other)
		refused(t, ds)
	})
	t.Run("one file system", func(t *testing.T) {
		if err := run(t, listTree(t, root, func(o *command.ListOptions) { o.OneFileSystem = true })); err != nil {
			t.Fatalf("a listing kept to one filesystem: %v", err)
		}
	})
}

// TestConfinedToDatasetDir: a manifests or patches directory that is a
// symbolic link out of the dataset directory is refused and nothing is
// written through it; nothing reaches what takes the name of a dataset
// directory renamed while the call runs, which fails when its spill
// directory is not yet made and otherwise writes the version into the
// directory it holds.
func TestConfinedToDatasetDir(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	src := openSource(t, root)

	for _, name := range []string{"manifests", "patches"} {
		ds := listTree(t, root)
		outside := t.TempDir()
		if err := os.Symlink(outside, filepath.Join(ds, name)); err != nil {
			t.Fatal(err)
		}
		_, err := refresh.Prepare(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds), Prefix: []byte("f/")})
		if err == nil {
			t.Errorf("%s a symbolic link out of the dataset: the call succeeded", name)
		}
		if names := dirNames(t, outside); len(names) != 0 {
			t.Errorf("%s a symbolic link out of the dataset: %v written outside", name, names)
		}
	}

	// The directory renamed, and another put at its name, at the first
	// batch, the directory's own entry, before the listing's spill
	// directory is made by the pathname: the call fails. At the second,
	// once the listing runs: every later write goes through the directory
	// the call holds, and the renamed directory receives the version.
	for at, moves := range map[int]bool{1: false, 2: true} {
		ds := listTree(t, root)
		moved := ds + "-moved"
		batch := 0
		res, err := refresh.Prepare(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds), Prefix: []byte("f/"),
			Emit: func(listing.WalkBatch) error {
				if batch++; batch == at {
					if err := os.Rename(ds, moved); err != nil {
						return err
					}
					return os.Mkdir(ds, 0o755)
				}
				return nil
			}})
		if names := dirNames(t, ds); len(names) != 0 {
			t.Fatalf("renamed at batch %d: what took the dataset directory's name holds %v", at, names)
		}
		if !moves {
			if err == nil {
				t.Fatalf("renamed at batch %d, before the listing: the call succeeded", at)
			}
			assertNoVersion(t, moved)
			assertNothingStaged(t, moved)
			continue
		}
		if err != nil {
			t.Fatalf("renamed at batch %d, during the listing: %v", at, err)
		}
		if _, err := os.Stat(filepath.Join(moved, "manifests", res.ManifestSHA256+".json")); err != nil {
			t.Fatalf("the renamed dataset directory lacks the version: %v", err)
		}
		for _, name := range dirNames(t, filepath.Join(moved, "patches")) {
			if !strings.HasSuffix(name, ".parquet") {
				t.Fatalf("the renamed dataset directory's patches holds %s after the call", name)
			}
		}
	}
}

// TestManifestLimit: a manifest a reader would refuse at its default
// limits is not installed.
func TestManifestLimit(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	src := openSource(t, root)

	ds := listTree(t, root)
	b, err := os.ReadFile(filepath.Join(ds, seekparquet.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	saved := *refresh.ManifestLimits
	refresh.ManifestLimits.ManifestBytes = int64(len(b)) + 16
	defer func() { *refresh.ManifestLimits = saved }()
	_, err = refresh.Prepare(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: digest(b), Prefix: []byte("f/")})
	if !errors.Is(err, refresh.ErrIncompatibleDataset) {
		t.Fatalf("a manifest past the reader's limit: %v, want ErrIncompatibleDataset", err)
	}
	assertNoVersion(t, ds)
}

// TestSpillsPastSortBuffer: a refresh of a directory whose rows are many
// times its SortBuffer spills rows to disk while it orders them, leaves
// no spill file behind, and gives a version whose entries are a fresh
// listing's.
func TestSpillsPastSortBuffer(t *testing.T) {
	var stats refresh.OrderStats
	*refresh.Ordered = func(s refresh.OrderStats) { stats = s }
	defer func() { *refresh.Ordered = nil }()
	t.Setenv("TMPDIR", t.TempDir())

	root := filepath.Join(t.TempDir(), "tree")
	var names []string
	for d := range 150 {
		for f := range 200 {
			names = append(names, fmt.Sprintf("big/d%03d/f%03d", d, f))
		}
	}
	mk(t, root, names...)
	coarse := func(o *command.ListOptions) { o.PartMaxRows = 10000 }
	ds := listTree(t, root, coarse)
	rm(t, root, "big/d077")
	mk(t, root, "big/d011/new")

	res, err := refresh.Prepare(context.Background(), refresh.Request{Source: openSource(t, root), DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds),
		Prefix: []byte("big/"), Workers: 8, SortBuffer: 128 << 10})
	if err != nil {
		t.Fatal(err)
	}
	if stats.SpillRows == 0 || stats.Rows != 149*201+1 {
		t.Fatalf("the listing ordered %d rows and spilled %d: want every row under big/, some spilled", stats.Rows, stats.SpillRows)
	}
	if left := dirNames(t, os.Getenv("TMPDIR")); len(left) != 0 {
		t.Fatalf("the refresh left %v in the temporary directory", left)
	}
	for _, name := range dirNames(t, filepath.Join(ds, "patches")) {
		if !strings.HasSuffix(name, ".parquet") {
			t.Fatalf("the refresh left %s in patches", name)
		}
	}

	fresh := listTree(t, root, coarse)
	got, want := walkRows(t, openVersion(t, ds, res.ManifestSHA256), ""), walkRows(t, openVersion(t, fresh, initialDigest(t, fresh)), "")
	compareEntries(t, "the refreshed version", got, want)
}

// TestUnreadIsIncomplete: a directory under the prefix that cannot be
// read reaches Emit as an Unread, in a batch of its own, and makes the
// refresh ErrIncompleteWalk with nothing written.
func TestUnreadIsIncomplete(t *testing.T) {
	if os.Getuid() == 0 {
		t.Skip("root reads a directory without permission")
	}
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	locked := filepath.Join(root, "a", "b", "d")
	if err := os.Chmod(locked, 0); err != nil {
		t.Fatal(err)
	}
	defer os.Chmod(locked, 0o755)

	var unread []string
	res, err := refresh.Prepare(context.Background(), refresh.Request{Source: openSource(t, root), DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds),
		Prefix: []byte("a/"), Emit: func(b listing.WalkBatch) error {
			for _, u := range b.Unread {
				if len(b.Entries) != 0 || len(b.Unread) != 1 || !errors.Is(u.Reason, listing.ErrAuth) {
					return fmt.Errorf("an Unread batch of %d entries and %d Unread, reason %v", len(b.Entries), len(b.Unread), u.Reason)
				}
				unread = append(unread, string(u.Key))
			}
			return nil
		}})
	if !errors.Is(err, refresh.ErrIncompleteWalk) || !slices.Equal(unread, []string{"a/b/d/"}) || res.Summary.Unread != 1 || res.Summary.Complete {
		t.Fatalf("a directory that cannot be read: %v, Unread %q, summary %+v; want ErrIncompleteWalk and the directory unread", err, unread, res.Summary)
	}
	assertNoVersion(t, ds)
	assertNothingStaged(t, ds)
}

// TestSpillOutsideTheTree: a refresh of the directory that holds the
// system's temporary directory lists nothing of its own: its spill is in
// the listing's directory, not there, so the new version's entries are a
// fresh listing's.
func TestSpillOutsideTheTree(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	mk(t, root, "tmp/", "tmp/kept")
	t.Setenv("TMPDIR", filepath.Join(root, "tmp"))
	ds := listTree(t, root)
	mk(t, root, "tmp/new")

	res := prepare(t, openSource(t, root), ds, initialDigest(t, ds), "tmp/")
	fresh := listTree(t, root)
	compareEntries(t, "the refreshed version", walkRows(t, openVersion(t, ds, res.ManifestSHA256), ""), walkRows(t, openVersion(t, fresh, initialDigest(t, fresh)), ""))
}

// TestSpillFollowsTheOpenedDirectory: a dataset directory given by a
// pathname through a symbolic link and "..", which the system resolves to
// another directory than the pathname's text cleans to, has its spill in
// the directory the system opens, under its patches/, while the listing
// runs; nothing is made in the directory the text names.
func TestSpillFollowsTheOpenedDirectory(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	base := t.TempDir()
	opened, textual := filepath.Join(base, "archive", "inventory"), filepath.Join(base, "work", "inventory")
	for _, dir := range []string{filepath.Join(base, "archive", "run"), textual} {
		if err := os.MkdirAll(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	if err := os.Rename(listTree(t, root), opened); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(filepath.Join(base, "archive", "run"), filepath.Join(base, "work", "link")); err != nil {
		t.Fatal(err)
	}
	given := filepath.Join(base, "work") + "/link/../inventory" // not cleaned: the system resolves link first

	var during []string
	batch := 0
	res, err := refresh.Prepare(context.Background(), refresh.Request{Source: openSource(t, root), DatasetDir: given, BaseManifestSHA256: initialDigest(t, opened),
		Prefix: []byte("a/"), Emit: func(listing.WalkBatch) error {
			if batch++; batch == 2 { // the listing runs: its spill directory is made
				during = dirNames(t, filepath.Join(opened, "patches"))
			}
			return nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.ContainsFunc(during, func(name string) bool { return strings.HasSuffix(name, "-spill.tmp") }) {
		t.Errorf("while the listing ran, the opened directory's patches held %q: no spill directory", during)
	}
	if names := dirNames(t, textual); len(names) != 0 {
		t.Errorf("the directory the pathname's text names holds %q", names)
	}
	if _, err := os.Stat(filepath.Join(opened, "manifests", res.ManifestSHA256+".json")); err != nil {
		t.Errorf("the opened directory lacks the version: %v", err)
	}
}

// TestRefusedPlacesRecordedTruncated: a place the reader would refuse, here
// one that leaves out no key of its range, is recorded as the range's
// count alone (unread_truncated), never published as a snapshot that would
// not reopen.
func TestRefusedPlacesRecordedTruncated(t *testing.T) {
	root := t.TempDir()
	if err := os.MkdirAll(filepath.Join(root, "a"), 0o755); err != nil {
		t.Fatal(err)
	}
	ds := listTree(t, root)
	base := openDataset(t, ds, initialDigest(t, ds))
	got, err := refresh.VersionWithPlace(context.Background(), base, "a/", reader.Unread{Key: []byte("z/"), Reason: reader.UnreadIOError})
	if err != nil {
		t.Fatal(err)
	}
	last := got[len(got)-1]
	if last.Unread != nil || !last.UnreadTruncated || last.Unreadable == nil || *last.Unreadable != 1 {
		t.Fatalf("the walked range records %v, truncated %v, count %v; want its count alone, 1", last.Unread, last.UnreadTruncated, last.Unreadable)
	}
}

// TestEmitPanicOnDrainer: a panic in Emit on a batch of walked entries,
// which the order stage's drainer hands on, is the preparation's error:
// the stage shuts down, and Prepare returns it.
func TestEmitPanicOnDrainer(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, "f/file")
	ds := listTree(t, root)
	src := openSource(t, root)
	first := initialDigest(t, ds)

	done := make(chan error, 1)
	go func() {
		defer func() {
			if v := recover(); v != nil {
				done <- fmt.Errorf("Prepare panicked: %v", v)
			}
		}()
		_, err := refresh.Prepare(t.Context(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: first, Prefix: []byte("f/"),
			Emit: func(b listing.WalkBatch) error {
				for _, e := range b.Entries {
					if string(e.Key) == "f/file" {
						panic("Emit")
					}
				}
				return nil
			}})
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "Emit panicked: Emit") {
			t.Fatalf("%v; want the preparation's error, Emit's panic", err)
		}
	case <-time.After(10 * time.Second):
		t.Fatal("Prepare did not return after Emit panicked on the drainer")
	}
	assertNothingStaged(t, ds)
}
