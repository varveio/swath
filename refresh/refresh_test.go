// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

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
	"sync"
	"syscall"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/command"
	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/reader/view"
	"github.com/varveio/swath/refresh"
	"github.com/varveio/swath/source"
	"github.com/varveio/swath/source/local"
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
			ctx := context.Background()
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

			d := openDataset(t, ds, version)
			if err := d.CheckSchema(ctx); err != nil {
				t.Fatal(err)
			}
			if m := d.Metadata(); m.CommittedObjectBytes != nil || m.InitialManifestSHA256 == nil || *m.InitialManifestSHA256 != first || len(m.RefreshedRanges) == 0 {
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
	want2 := []string{`"a"`, `"a\x00"`, `"a/"`, `"a0"`}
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
		res, err := refresh.PrepareDirectory(ctx, refresh.Request{
			Source: src, DatasetDir: ds, BaseManifestSHA256: first, Prefix: []byte(prefix), MaxRowBytes: 1 << 20, Workers: 4,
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

// TestAncestorMissing: a directory above the walked one that is absent or
// not a directory is ErrIncompleteWalk, and no version is written.
func TestAncestorMissing(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	src := openSource(t, root)
	first := initialDigest(t, ds)

	for _, prefix := range []string{"gone/x/", "a/gone/x/", "g/x/", "a/b/c/x/"} {
		_, err := refresh.PrepareDirectory(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: first, Prefix: []byte(prefix), MaxRowBytes: 1 << 20})
		if !errors.Is(err, refresh.ErrIncompleteWalk) {
			t.Errorf("%s: %v, want ErrIncompleteWalk", prefix, err)
		}
	}
	assertNoVersion(t, ds)
}

// TestContentAddressed: the same directory refreshed twice from the same
// base with nothing changed writes the same part, once, and two versions,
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
	part := patchOf(t, ds, r1.ManifestSHA256)
	if p := patchOf(t, ds, r2.ManifestSHA256); p != part {
		t.Fatalf("parts %s and %s for the same rows", part, p)
	}
	if names := dirNames(t, filepath.Join(ds, "patches")); len(names) != 1 {
		t.Fatalf("patches/ holds %v, want the one part", names)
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
			_, err := refresh.PrepareDirectory(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: first, Prefix: []byte("p/"), MaxRowBytes: 1 << 20,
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
	name := filepath.Join(ds, filepath.FromSlash(patchOf(t, ds, r3.ManifestSHA256)))
	if err := os.Remove(name); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(name, []byte("other bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	versions := dirNames(t, filepath.Join(ds, "manifests"))
	_, err := refresh.PrepareDirectory(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: first, Prefix: []byte("f/"), MaxRowBytes: 1 << 20})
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

// TestNothingVisibleOnFailure: an Emit error and rows past MaxRowBytes stop
// the call with no version written, the walk's summary returned; a
// malformed request is listing.ErrInvalidRequest.
func TestNothingVisibleOnFailure(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	src := openSource(t, root)
	first := initialDigest(t, ds)
	req := func(prefix string, budget int64, emit func(listing.WalkBatch) error) refresh.Request {
		return refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: first, Prefix: []byte(prefix), MaxRowBytes: budget, Emit: emit}
	}

	stop := errors.New("stop")
	res, err := refresh.PrepareDirectory(ctx, req("a/", 1<<20, func(listing.WalkBatch) error { return stop }))
	if !errors.Is(err, stop) || res.ManifestSHA256 != "" || res.Summary.Evidence.Started == nil {
		t.Fatalf("Emit's error: %+v, %v; want it, the walk's summary and no version", res, err)
	}
	assertNoVersion(t, ds)

	// "a/" fits, "a/b/" exceeds what is left once the walk's rows are taken.
	res, err = refresh.PrepareDirectory(ctx, req("a/b/", 128+2+128+4+128, nil))
	if !errors.Is(err, refresh.ErrRowBudgetExceeded) || res.Summary.Evidence.Started == nil {
		t.Fatalf("past the budget: %+v, %v; want ErrRowBudgetExceeded and the walk's summary", res, err)
	}
	// "a/gone/" is absent, so its walk takes no row; its ranges take 36
	// bytes and "a/" alone, 130, exceeds the 129 left.
	res, err = refresh.PrepareDirectory(ctx, req("a/gone/", 36+129, nil))
	if !errors.Is(err, refresh.ErrRowBudgetExceeded) || res.Summary.Entries != 0 {
		t.Fatalf("an ancestor past the budget: %+v, %v; want ErrRowBudgetExceeded with no row walked", res, err)
	}
	assertNoVersion(t, ds)

	for _, tc := range []struct {
		name string
		edit func(*refresh.Request)
	}{
		{"no source", func(r *refresh.Request) { r.Source = nil }},
		{"no directory", func(r *refresh.Request) { r.DatasetDir = "" }},
		{"a digest in capitals", func(r *refresh.Request) { r.BaseManifestSHA256 = strings.ToUpper(first) }},
		{"the root", func(r *refresh.Request) { r.Prefix = nil }},
		{"a file's key", func(r *refresh.Request) { r.Prefix = []byte("g") }},
		{"a zero budget", func(r *refresh.Request) { r.MaxRowBytes = 0 }},
	} {
		r := req("a/", 1<<20, nil)
		tc.edit(&r)
		if _, err := refresh.PrepareDirectory(ctx, r); !errors.Is(err, listing.ErrInvalidRequest) {
			t.Errorf("%s: %v, want listing.ErrInvalidRequest", tc.name, err)
		}
	}
	missing := req("a/", 1<<20, nil)
	missing.BaseManifestSHA256 = strings.Repeat("0", 64)
	if _, err := refresh.PrepareDirectory(ctx, missing); !errors.Is(err, fs.ErrNotExist) {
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
		_, err := refresh.PrepareDirectory(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds), Prefix: []byte("f/"), MaxRowBytes: 1 << 20})
		return err
	}
	refused := func(t *testing.T, ds string) {
		t.Helper()
		if err := run(t, ds); !errors.Is(err, refresh.ErrIncompatibleDataset) {
			t.Fatalf("PrepareDirectory: %v, want ErrIncompatibleDataset", err)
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
		ds := filepath.Join(root, "f", "out")
		listInto(t, root, ds)
		defer rm(t, root, "f/out")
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
		_, err := refresh.PrepareDirectory(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds), Prefix: []byte("\xff/"), MaxRowBytes: 1 << 20})
		if !errors.Is(err, refresh.ErrIncompatibleDataset) {
			t.Fatalf("PrepareDirectory: %v, want ErrIncompatibleDataset", err)
		}
	})
	t.Run("a column a refresh does not read", func(t *testing.T) {
		ds := listTree(t, root)
		editManifest(t, ds, func(ext map[string]any) {
			ext["collected"].(map[string]any)["columns"] = []string{"link_target", "owner_id"}
		})
		refused(t, ds)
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
// written through it; the dataset directory renamed while the call runs
// still receives the version, and nothing reaches what took its name.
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
		_, err := refresh.PrepareDirectory(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds), Prefix: []byte("f/"), MaxRowBytes: 1 << 20})
		if err == nil {
			t.Errorf("%s a symbolic link out of the dataset: the call succeeded", name)
		}
		if names := dirNames(t, outside); len(names) != 0 {
			t.Errorf("%s a symbolic link out of the dataset: %v written outside", name, names)
		}
	}

	ds := listTree(t, root)
	moved := ds + "-moved"
	var once bool
	res, err := refresh.PrepareDirectory(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds), Prefix: []byte("f/"), MaxRowBytes: 1 << 20,
		Emit: func(listing.WalkBatch) error {
			if !once {
				once = true
				if err := os.Rename(ds, moved); err != nil {
					return err
				}
				return os.Mkdir(ds, 0o755)
			}
			return nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	if names := dirNames(t, ds); len(names) != 0 {
		t.Fatalf("what took the dataset directory's name holds %v", names)
	}
	if _, err := os.Stat(filepath.Join(moved, "manifests", res.ManifestSHA256+".json")); err != nil {
		t.Fatalf("the renamed dataset directory lacks the version: %v", err)
	}
}

// TestLimitsBeforeWork: a prefix past the key length a listing keeps is
// refused, and one whose replaced key ranges alone exceed MaxRowBytes is
// ErrRowBudgetExceeded, both before the dataset directory is opened (here
// it does not exist); a manifest a reader would refuse at its default
// limits is not installed.
func TestLimitsBeforeWork(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	src := openSource(t, root)
	missing := filepath.Join(t.TempDir(), "no-dataset")
	req := func(prefix string, budget int64) refresh.Request {
		return refresh.Request{Source: src, DatasetDir: missing, BaseManifestSHA256: strings.Repeat("0", 64), Prefix: []byte(prefix), MaxRowBytes: budget}
	}

	if _, err := refresh.PrepareDirectory(ctx, req(strings.Repeat("a/", 16385), 1<<40)); !errors.Is(err, listing.ErrUnsupported) {
		t.Errorf("a prefix of %d bytes: %v, want listing.ErrUnsupported", 2*16385, err)
	}
	if _, err := refresh.PrepareDirectory(ctx, req(strings.Repeat("a/", 16000), 1<<20)); !errors.Is(err, refresh.ErrRowBudgetExceeded) {
		t.Errorf("16,000 directories deep within 1 MiB: %v, want ErrRowBudgetExceeded", err)
	}

	ds := listTree(t, root)
	b, err := os.ReadFile(filepath.Join(ds, seekparquet.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	saved := *refresh.ManifestLimits
	refresh.ManifestLimits.ManifestBytes = int64(len(b)) + 16
	defer func() { *refresh.ManifestLimits = saved }()
	_, err = refresh.PrepareDirectory(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: digest(b), Prefix: []byte("f/"), MaxRowBytes: 1 << 20})
	if !errors.Is(err, refresh.ErrIncompatibleDataset) {
		t.Fatalf("a manifest past the reader's limit: %v, want ErrIncompatibleDataset", err)
	}
	assertNoVersion(t, ds)
}

// prepare refreshes prefix of the listing in ds at base and fails the test
// on error.
func prepare(t *testing.T, src *source.Source, ds, base, prefix string) refresh.Result {
	t.Helper()
	res, err := refresh.PrepareDirectory(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: base, Prefix: []byte(prefix), MaxRowBytes: 1 << 20})
	if err != nil {
		t.Fatalf("PrepareDirectory %s: %v", prefix, err)
	}
	return res
}

func openSource(t *testing.T, root string) *source.Source {
	t.Helper()
	dir, err := os.OpenFile(root, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { dir.Close() })
	src, err := local.Open(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() })
	return src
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
	d, err := reader.OpenDirVersion(context.Background(), ds, version, seekparquet.OpenOptions{})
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

// patchOf is the path of the one part under patches/ that version names.
func patchOf(t *testing.T, ds, version string) string {
	t.Helper()
	var out []string
	for _, f := range openDataset(t, ds, version).Metadata().Manifest.Files() {
		if strings.HasPrefix(f.Path, "patches/") {
			out = append(out, f.Path)
		}
	}
	if len(out) != 1 {
		t.Fatalf("version %s names parts %q under patches/, want one", version, out)
	}
	return out[0]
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
	p := filepath.Join(ds, seekparquet.ManifestName)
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
		out["page "+dir] = pages(t, inv, dir)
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

// pages reads every page of dir's level, two entries at a time.
func pages(t *testing.T, inv *view.Inventory, dir string) string {
	t.Helper()
	var out []string
	token := ""
	for {
		p, err := inv.Page(context.Background(), listing.PageRequest{Prefix: []byte(dir), Limit: 2, Token: token})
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
