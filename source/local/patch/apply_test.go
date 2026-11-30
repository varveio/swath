// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package patch_test

import (
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"path"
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
	"github.com/varveio/swath/source"
	"github.com/varveio/swath/source/local/patch"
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

// refresh is one capture and apply: the directory and the directories
// above it to restate.
type refresh struct {
	prefix    string
	ancestors []string
}

// TestApplyMatchesFreshListing: after each change to the tree and the
// refreshes that cover it, every view read of the new version (each key's
// Lookup, every level's pages, a walk and a summary of every directory)
// answers what a fresh listing of the changed tree answers; the version
// the refreshes started from still answers what the first listing did.
func TestApplyMatchesFreshListing(t *testing.T) {
	for _, tc := range []struct {
		name      string
		change    func(t *testing.T, root string)
		refreshes []refresh
	}{
		{"file added", func(t *testing.T, root string) { mk(t, root, "f/new") }, []refresh{{"f/", nil}}},
		{"file deleted", func(t *testing.T, root string) { rm(t, root, "f/x") }, []refresh{{"f/", nil}}},
		{"file renamed", func(t *testing.T, root string) { mv(t, root, "f/x", "f/sub/x2") }, []refresh{{"f/", nil}}},
		{"directory emptied", func(t *testing.T, root string) { rm(t, root, "f/sub/y") }, []refresh{{"f/sub/", []string{"f/"}}}},
		{"directory deleted", func(t *testing.T, root string) { rm(t, root, "f") }, []refresh{{"f/", nil}}},
		{"nested directory deleted", func(t *testing.T, root string) { rm(t, root, "a/b/d") }, []refresh{{"a/b/d/", []string{"a/", "a/b/"}}}},
		{"new directory under an existing parent", func(t *testing.T, root string) { mk(t, root, "a/n/", "a/n/q") }, []refresh{{"a/n/", []string{"a/"}}}},
		{"file replaced by a directory", func(t *testing.T, root string) { rm(t, root, "g"); mk(t, root, "g/", "g/in") }, []refresh{{"g/", nil}}},
		{"file replaced by a directory above the refreshed one", func(t *testing.T, root string) { rm(t, root, "m"); mk(t, root, "m/", "m/n/", "m/n/o") },
			[]refresh{{"m/n/", []string{"m/"}}}},
		{"directory replaced by a file", func(t *testing.T, root string) { rm(t, root, "p/h"); mk(t, root, "p/h") }, []refresh{{"p/", nil}}},
		{"a/b/ then a/", func(t *testing.T, root string) { rm(t, root, "a/b/c"); mk(t, root, "a/b/c2", "a/e2") },
			[]refresh{{"a/b/", []string{"a/"}}, {"a/", nil}}},
		{"the same directory twice", func(t *testing.T, root string) { mk(t, root, "f/new") }, []refresh{{"f/", nil}, {"f/", nil}}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx := context.Background()
			root := filepath.Join(t.TempDir(), "tree")
			mk(t, root, baseTree...)
			ds := listTree(t, root)
			before := reads(t, openVersion(t, ds, ""), root)

			tc.change(t, root)
			src := openSource(t, root)
			manifest := ""
			for i, r := range tc.refreshes {
				v := capture(t, src, ds, manifest, r, fmt.Sprintf("p%d", i))
				manifest = v.Manifest
			}

			fresh := reads(t, openVersion(t, listTree(t, root), ""), root)
			got := reads(t, openVersion(t, ds, manifest), root)
			compareReads(t, "the refreshed version", got, fresh)
			compareReads(t, "the first version", reads(t, openVersion(t, ds, ""), root), before)

			d, err := reader.OpenDir(ctx, ds, seekparquet.OpenOptions{ManifestPath: manifest})
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			if err := d.CheckSchema(ctx); err != nil {
				t.Fatal(err)
			}
			if m := d.Metadata(); m.CommittedObjectBytes != nil || m.OriginManifestSHA256 == nil || len(m.Refreshed) == 0 {
				t.Fatalf("refreshed metadata: committed %v, origin %v, refreshed %d", m.CommittedObjectBytes, m.OriginManifestSHA256, len(m.Refreshed))
			}
		})
	}
}

// TestApplyRefreshedRanges: the extension records each replaced key range
// with its walk's window, in key order; a later refresh replaces what it
// covers of an earlier one; the origin digest is the first manifest's and
// is carried forward; other members are kept.
func TestApplyRefreshedRanges(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	src := openSource(t, root)
	first, err := os.ReadFile(filepath.Join(ds, seekparquet.ManifestName))
	if err != nil {
		t.Fatal(err)
	}

	v1 := capture(t, src, ds, "", refresh{"a/b/", []string{"a/"}}, "one")
	v2 := capture(t, src, ds, v1.Manifest, refresh{"a/", nil}, "two")
	m1, m2 := metadata(t, ds, v1.Manifest), metadata(t, ds, v2.Manifest)

	want1 := []string{`"a"`, `"a\x00"`, `"a/"`, `"a/\x00"`, `"a/b"`, `"a/b\x00"`, `"a/b/"`, `"a/b0"`}
	if got := rangeKeys(m1.Refreshed); !slices.Equal(got, want1) {
		t.Fatalf("first refresh's ranges %q, want %q", got, want1)
	}
	want2 := []string{`"a"`, `"a\x00"`, `"a/"`, `"a0"`}
	if got := rangeKeys(m2.Refreshed); !slices.Equal(got, want2) {
		t.Fatalf("second refresh's ranges %q, want %q", got, want2)
	}
	if !m2.Refreshed[0].ListingStartedAt.After(*m1.Refreshed[0].ListingFinishedAt) {
		t.Fatalf("the later refresh kept the earlier window: %v, %v", m2.Refreshed[0], m1.Refreshed[0])
	}
	origin := fmt.Sprintf("%x", sha256.Sum256(first))
	if *m1.OriginManifestSHA256 != origin || *m2.OriginManifestSHA256 != origin {
		t.Fatalf("origin %s, %s; want the first manifest's %s", *m1.OriginManifestSHA256, *m2.OriginManifestSHA256, origin)
	}
	if b, err := os.ReadFile(filepath.Join(ds, v2.Manifest)); err != nil || fmt.Sprintf("%x", sha256.Sum256(b)) != v2.SHA256 || v2.Manifest != "manifests/"+v2.SHA256+".json" {
		t.Fatalf("version %+v does not name its bytes: %v", v2, err)
	}
	m0 := metadata(t, ds, "")
	if *m2.Source.URI != *m0.Source.URI || *m2.Coverage.ListingStartedAt != *m0.Coverage.ListingStartedAt || m2.WrittenBy == nil || *m2.WrittenBy.Version != *m0.WrittenBy.Version {
		t.Fatalf("members not carried over: %+v", m2)
	}

	// Applying the same patch again to the same version writes the same
	// bytes, which is not an error.
	d, err := reader.OpenDir(ctx, ds, seekparquet.OpenOptions{ManifestPath: v1.Manifest})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	again, err := patch.Apply(ctx, d, ds, "patches/two/part-00000.parquet", lastResult, lastPublished)
	if err != nil || again != v2 {
		t.Fatalf("Apply again = %+v, %v; want %+v", again, err, v2)
	}
}

// TestApplyEvidence: an answer is dated by the oldest window among the
// listing's and the refreshed ranges it reads; a directory found absent is
// dated proof of absence; a page token issued before a refresh continues
// after it, and one of another dataset is refused.
func TestApplyEvidence(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	for i := range 6 {
		mk(t, root, fmt.Sprintf("f/sub/n%d", i))
	}
	ds := listTree(t, root)
	src := openSource(t, root)
	listed := openVersion(t, ds, "")

	// A page token of the first version, issued before any refresh.
	page, err := listed.Page(ctx, listing.PageRequest{Prefix: []byte("f/sub/"), Limit: 3})
	if err != nil || page.Next == "" {
		t.Fatalf("first page %+v, %v", page, err)
	}

	rm(t, root, "a/b/d")
	v1 := capture(t, src, ds, "", refresh{"f/sub/", nil}, "one")
	v2 := capture(t, src, ds, v1.Manifest, refresh{"a/b/d/", nil}, "two")
	inv := openVersion(t, ds, v2.Manifest)
	m := metadata(t, ds, v2.Manifest)
	window := func(key string) (time.Time, time.Time) {
		for _, r := range m.Refreshed {
			if string(r.StartKey) == key {
				return *r.ListingStartedAt, *r.ListingFinishedAt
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
	if _, err := openVersion(t, other, "").Page(ctx, listing.PageRequest{Prefix: []byte("f/sub/"), Limit: 3, Token: page.Next}); !errors.Is(err, listing.ErrInvalidToken) {
		t.Fatalf("a token of another dataset: %v, want ErrInvalidToken", err)
	}
}

// TestApplyRefuses: Apply writes nothing for a dataset that is not a local
// listing or whose listing left entries out, for a Result without a
// window, for a part with rows outside the replaced keys, and for a patch
// whose rows lack a column the listing collected; it admits a listing
// kept to one filesystem.
func TestApplyRefuses(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	src := openSource(t, root)
	const part = "patches/f/part-00000.parquet"

	apply := func(t *testing.T, ds string, edit func(*patch.Result)) error {
		t.Helper()
		res, _ := captureOnly(t, src, filepath.Join(ds, "patches", "f"), refresh{"f/", nil})
		if edit != nil {
			edit(&res)
		}
		d, err := reader.OpenDir(ctx, ds, seekparquet.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		_, err = patch.Apply(ctx, d, ds, part, res, time.Now())
		if _, serr := os.Stat(filepath.Join(ds, "manifests")); err != nil && !errors.Is(serr, os.ErrNotExist) {
			t.Fatalf("a refused Apply wrote manifests: %v", serr)
		}
		return err
	}
	refused := func(t *testing.T, ds string, edit func(*patch.Result), want error) {
		t.Helper()
		if err := apply(t, ds, edit); !errors.Is(err, want) {
			t.Fatalf("Apply: %v, want %v", err, want)
		}
	}

	t.Run("filtered", func(t *testing.T) {
		refused(t, listTree(t, root, func(o *command.ListOptions) { o.Exclude = []string{"*.txt"} }), nil, patch.ErrRefused)
	})
	t.Run("no dirs", func(t *testing.T) {
		refused(t, listTree(t, root, func(o *command.ListOptions) { o.NoDirs = true }), nil, patch.ErrRefused)
	})
	t.Run("an exclusion inside the directory", func(t *testing.T) {
		ds := filepath.Join(root, "f", "out")
		listInto(t, root, ds)
		defer rm(t, root, "f/out")
		refused(t, ds, nil, patch.ErrRefused)
	})
	t.Run("not a local listing", func(t *testing.T) {
		ds := listTree(t, root)
		editManifest(t, ds, func(ext map[string]any) { ext["source"].(map[string]any)["kind"] = "s3" })
		refused(t, ds, nil, patch.ErrRefused)
	})
	t.Run("coverage unstated", func(t *testing.T) {
		ds := listTree(t, root)
		editManifest(t, ds, func(ext map[string]any) { delete(ext["coverage"].(map[string]any), "filters") })
		refused(t, ds, nil, patch.ErrRefused)
	})
	t.Run("no window", func(t *testing.T) {
		refused(t, listTree(t, root), func(r *patch.Result) { r.Finished = time.Time{} }, listing.ErrInvalidRequest)
	})
	t.Run("rows outside the spans", func(t *testing.T) {
		refused(t, listTree(t, root), func(r *patch.Result) {
			r.Prefix, r.Directory = []byte("g/"), &patch.Range{Key: []byte("g/"), Start: 0, End: r.Rows}
		}, listing.ErrInvalidRequest)
	})
	t.Run("no columns recorded", func(t *testing.T) {
		refused(t, listTree(t, root), func(r *patch.Result) { r.Collected = reader.Collected{} }, patch.ErrRefused)
	})
	t.Run("a column the listing collected", func(t *testing.T) {
		ds := listTree(t, root)
		res := captureFor(t, src, &reader.Collected{Metadata: new("stat")}, refresh{"f/", nil}, filepath.Join(ds, filepath.FromSlash(part)))
		if _, err := patch.Apply(ctx, openDataset(t, ds, ""), ds, part, res, time.Now()); !errors.Is(err, patch.ErrRefused) {
			t.Fatalf("Apply of a patch without link targets to a listing of them: %v, want patch.ErrRefused", err)
		}
		if _, err := os.Stat(filepath.Join(ds, "manifests")); !errors.Is(err, os.ErrNotExist) {
			t.Fatalf("a refused Apply wrote manifests: %v", err)
		}
	})
	t.Run("one file system", func(t *testing.T) {
		if err := apply(t, listTree(t, root, func(o *command.ListOptions) { o.OneFileSystem = true }), nil); err != nil {
			t.Fatalf("a listing kept to one filesystem: %v", err)
		}
	})
}

// lastResult and lastPublished are the inputs of capture's last Apply.
var (
	lastResult    patch.Result
	lastPublished time.Time
)

// capture walks r.prefix in src, restating r.ancestors as src looks them
// up, writes the part under ds and applies it to the version manifest
// ("" for manifest.json).
func capture(t *testing.T, src *source.Source, ds, manifest string, r refresh, id string) patch.Version {
	t.Helper()
	ctx := context.Background()
	part := path.Join("patches", id, "part-00000.parquet")
	res, wrote := captureOnly(t, src, filepath.Join(ds, "patches", id), r)
	if !wrote {
		part = ""
	}

	d, err := reader.OpenDir(ctx, ds, seekparquet.OpenOptions{ManifestPath: manifest})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	lastResult, lastPublished = res, time.Now()
	v, err := patch.Apply(ctx, d, ds, part, res, lastPublished)
	if err != nil {
		t.Fatalf("Apply %s: %v", r.prefix, err)
	}
	return v
}

// captureOnly walks r.prefix into a part in dir, part-00000.parquet, and
// reports whether it wrote one.
func captureOnly(t *testing.T, src *source.Source, dir string, r refresh) (patch.Result, bool) {
	t.Helper()
	ctx := context.Background()
	c := newCapture(t, src, r.prefix, 1<<20)
	for _, a := range r.ancestors {
		if err := c.AddAncestor(ctx, []byte(a)); err != nil {
			t.Fatal(err)
		}
	}
	if _, err := c.Walk(ctx, listing.WalkRequest{Prefix: []byte(r.prefix)}, nil); err != nil && !errors.Is(err, listing.ErrNotFound) {
		t.Fatalf("Walk %s: %v", r.prefix, err)
	}
	if err := os.MkdirAll(dir, 0o755); err != nil {
		t.Fatal(err)
	}
	res, err := c.Write(ctx, filepath.Join(dir, "part-00000.parquet"))
	if err != nil {
		t.Fatalf("Write %s: %v", r.prefix, err)
	}
	return res, res.Rows > 0
}

// listTree lists root with swath's own command into a new dataset
// directory, in parts of at most three rows, so that a patch cuts parts.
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

// openVersion opens the inventory of the dataset at ds, at manifest.
func openVersion(t *testing.T, ds, manifest string) *view.Inventory {
	t.Helper()
	ctx := context.Background()
	d, err := reader.OpenDir(ctx, ds, seekparquet.OpenOptions{ManifestPath: manifest})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	if err := d.CheckSchema(ctx); err != nil {
		t.Fatal(err)
	}
	inv, err := view.Open(d)
	if err != nil {
		t.Fatal(err)
	}
	return inv
}

func metadata(t *testing.T, ds, manifest string) reader.Metadata {
	t.Helper()
	d, err := reader.OpenDir(context.Background(), ds, seekparquet.OpenOptions{ManifestPath: manifest})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	return d.Metadata()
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
	keys = append(keys, "f/new", "f/sub/x2", "a/n/", "g/in", "m/n/o", "a/b/c2", "a/e2")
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
