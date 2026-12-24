// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package refresh_test

import (
	"context"
	"errors"
	"fmt"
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
	"github.com/varveio/swath/refresh"
)

// TestPatchMatchesPrepare: a refresh made in two halves, the patch carried
// as JSON from the directory it was read into, writes a version that
// answers every view read as the version Prepare writes of the same change
// does, and as a fresh listing of the changed tree does, and replaces the
// same ranges; whether the patch's files are opened from a directory or
// from a source, when no directory holds them.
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
		for _, way := range filesWays {
			t.Run(tc.name+", "+way.name, func(t *testing.T) {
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
				var read, res, twinRes refresh.Result
				for _, prefix := range tc.refreshes {
					read, res = patchedFrom(t, way.from, src, ds, version, prefix)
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
				if read.Summary.Entries != twinRes.Summary.Entries || read.Absent != twinRes.Absent || !read.Summary.Complete {
					t.Fatalf("the read's summary %+v absent %v, Prepare's %+v absent %v", read.Summary, read.Absent, twinRes.Summary, twinRes.Absent)
				}
			})
		}
	}
}

// TestApplyPatchRefuses: a patch for another snapshot, with a part whose
// bytes are not its digest's, named twice or missing, with ranges a read
// of its prefix does not replace, dated backwards or recording a place
// above the prefix or outside its range (reader.RefreshedRange.Check, whose
// every refusal TestRefreshedRangeCheck covers), or with rows of another
// prefix, is ErrInvalidPatch, and leaves no file in the listing's
// directory: no version, no part and no temporary file. So it is with its
// files from a directory and from a source.
func TestApplyPatchRefuses(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	first := initialDigest(t, ds)
	mk(t, root, "f/new")
	src := openSource(t, root)
	other, _, otherDir := readPatch(t, src, ds, first, "a/b/")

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
		{"a sound part under another digest", func(t *testing.T, p *refresh.Patch, dir string) {
			part := &p.Parts[len(p.Parts)-1]
			from := filepath.Join(dir, filepath.FromSlash(part.Path))
			part.SHA256 = strings.Repeat("0", 64)
			part.Path = "patches/" + part.SHA256 + ".parquet"
			copyFile(t, from, filepath.Join(dir, filepath.FromSlash(part.Path)))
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
		{"rows of another prefix", func(t *testing.T, p *refresh.Patch, dir string) {
			for _, part := range other.Parts {
				copyFile(t, filepath.Join(otherDir, filepath.FromSlash(part.Path)), filepath.Join(dir, filepath.FromSlash(part.Path)))
			}
			p.Parts = other.Parts
		}},
	} {
		for _, way := range filesWays {
			t.Run(tc.name+", "+way.name, func(t *testing.T) {
				p, _, dir := readPatch(t, src, ds, first, "f/")
				tc.tamper(t, &p, dir)
				_, err := refresh.ApplyPatch(context.Background(), way.from(t, applyRequest(ds, first, p, dir)))
				if !errors.Is(err, refresh.ErrInvalidPatch) {
					t.Fatalf("ApplyPatch: %v, want ErrInvalidPatch", err)
				}
				assertNothingStaged(t, ds)
			})
		}
	}
}

// walked is the last range of p, the walked range's.
func walked(p *refresh.Patch) *reader.RefreshedRange {
	return &p.Ranges[len(p.Ranges)-1]
}

// TestApplyPatchRefusesFilteredListing: a patch applied to a listing a
// filter left keys out of, or one at the names tier, is
// ErrIncompatibleDataset, as Prepare refuses a refresh of it: a read where
// the source is would refuse it too, and its rows would replace keys the
// listing never held, or rows of another tier. Nothing is written.
func TestApplyPatchRefusesFilteredListing(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	whole := listTree(t, root)
	src := openSource(t, root)
	p, _, dir := readPatch(t, src, whole, initialDigest(t, whole), "f/")

	for _, tc := range []struct {
		name string
		opt  func(*command.ListOptions)
	}{
		{"--exclude", func(o *command.ListOptions) { o.Exclude = []string{"*.txt"} }},
		{"--no-dirs", func(o *command.ListOptions) { o.NoDirs = true }},
		{"the names tier", func(o *command.ListOptions) { o.Metadata = "names" }},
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
			if err := refresh.CheckPatchBase(baseManifest(t, ds, first), p.Prefix); !errors.Is(err, refresh.ErrIncompatibleDataset) {
				t.Fatalf("CheckPatchBase: %v, want ErrIncompatibleDataset", err)
			}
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

	p, _, dir := readPatch(t, src, ds, first, "a/b/")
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
// let the reader read, or whose new snapshot's manifest they do not, though
// they read the listing, is ErrInvalidPatch, and nothing of it is written.
func TestApplyPatchLimits(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	first := initialDigest(t, ds)
	for i := range 200 {
		mk(t, root, fmt.Sprintf("f/n%03d", i))
	}
	p, _, dir := readPatch(t, openSource(t, root), ds, first, "f/")

	for _, tc := range []struct {
		name   string
		limits seekparquet.Limits
	}{
		// The listing's pages hold at most 3 values (listTree), the
		// patch's part a page of 200.
		{"a page of a part", seekparquet.Limits{PageValues: 100}},
		// The new manifest records the ranges replaced, which the base's
		// does not.
		{"the new manifest", seekparquet.Limits{ManifestBytes: int64(len(baseManifest(t, ds, first)))}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			req := applyRequest(ds, first, p, dir)
			req.Limits = tc.limits
			_, err := refresh.ApplyPatch(context.Background(), req)
			if !errors.Is(err, refresh.ErrInvalidPatch) {
				t.Fatalf("ApplyPatch past its limits: %v, want ErrInvalidPatch", err)
			}
			assertNothingStaged(t, ds)
		})
	}
}

// TestPatchRecordsPlacesAsPrepare: a read that records places it could
// not read, by their keys or past the bound by their count, or that is
// split around the listing's own output, is recorded by a refresh made in
// two halves, the patch carried as JSON, as Prepare records it; and the
// read reports of itself what Prepare's does.
func TestPatchRecordsPlacesAsPrepare(t *testing.T) {
	for _, tc := range []struct {
		name   string
		bound  int64
		own    bool
		locked []string
	}{
		{"a place unread", 0, false, []string{"a/b/d"}},
		{"places past the bound", 2, false, []string{"a/l1", "a/l2", "a/l3"}},
		{"the listing's own output", 0, true, nil},
		{"the listing's own output and places past the bound", 2, true, []string{"a/l1", "a/l2", "a/l3"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if tc.bound > 0 {
				listed := *refresh.MaxUnreadListed
				t.Cleanup(func() { *refresh.MaxUnreadListed = listed })
				*refresh.MaxUnreadListed = tc.bound
			}
			root := filepath.Join(t.TempDir(), "tree")
			mk(t, root, append(slices.Clone(baseTree), "a/l1/", "a/l2/", "a/l3/", "a/out/x")...)
			ds := filepath.Join(t.TempDir(), "ds")
			if tc.own {
				ds = filepath.Join(root, "a", "out", "ds")
			}
			listInto(t, root, ds)
			twin := filepath.Join(t.TempDir(), "twin")
			if err := os.CopyFS(twin, os.DirFS(ds)); err != nil {
				t.Fatal(err)
			}
			first := initialDigest(t, ds)
			lock(t, root, 0, tc.locked...)
			src := openSource(t, root)

			twinRes := preparePartial(t, src, twin, first, "a/")
			read, res := patched(t, src, ds, first, "a/", func(r *refresh.ReadPatchRequest) { r.AllowUnread = true })
			if got, want := placesOf(res.Replaced), placesOf(twinRes.Replaced); !slices.Equal(got, want) {
				t.Fatalf("the patch replaced %q, Prepare %q", got, want)
			}
			if got, want := recorded(t, ds, res.ManifestSHA256), recorded(t, twin, twinRes.ManifestSHA256); !slices.Equal(got, want) || len(tc.locked) > 0 && len(got) == 0 {
				t.Fatalf("the patched version records %q, Prepare's %q", got, want)
			}
			if read.Summary.Unread != twinRes.Summary.Unread || !slices.Equal(read.LeftOut, twinRes.LeftOut) || read.CompleteButLeftOut != twinRes.CompleteButLeftOut ||
				!slices.Equal(res.LeftOut, twinRes.LeftOut) || tc.own != (len(read.LeftOut) > 0) {
				t.Fatalf("the read's report: unread %d, left out %q (applied %q), complete but it %v; Prepare's %d, %q, %v",
					read.Summary.Unread, read.LeftOut, res.LeftOut, read.CompleteButLeftOut, twinRes.Summary.Unread, twinRes.LeftOut, twinRes.CompleteButLeftOut)
			}
		})
	}
}

// placesOf describes ranges by their keys and the places each records.
func placesOf(ranges []reader.RefreshedRange) []string {
	var out []string
	for _, r := range ranges {
		out = append(out, fmt.Sprintf("%q-%q: %s", r.StartKey, r.EndKey, strings.Join(unreadOf(r), ", ")))
	}
	return out
}

// TestReadPatchRefuses: a request without a source, a patch directory, a
// base manifest or a prefix, or with a prefix longer than ApplyPatch
// takes, is listing.ErrInvalidRequest, and one whose
// base manifest a reader would not read is ErrIncompatibleDataset; nothing
// is written into the patch directory.
func TestReadPatchRefuses(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	src := openSource(t, root)
	base := baseManifest(t, ds, initialDigest(t, ds))

	for _, tc := range []struct {
		name string
		edit func(*refresh.ReadPatchRequest)
		want error
	}{
		{"no source", func(r *refresh.ReadPatchRequest) { r.Source = nil }, listing.ErrInvalidRequest},
		{"no patch directory", func(r *refresh.ReadPatchRequest) { r.PatchDir = "" }, listing.ErrInvalidRequest},
		{"no base manifest", func(r *refresh.ReadPatchRequest) { r.BaseManifest = nil }, listing.ErrInvalidRequest},
		{"no prefix", func(r *refresh.ReadPatchRequest) { r.Prefix = nil }, listing.ErrInvalidRequest},
		{"a prefix longer than a manifest's key", func(r *refresh.ReadPatchRequest) {
			r.Prefix = []byte(strings.Repeat("d/", reader.ManifestKeyBytes/2+1))
		}, listing.ErrInvalidRequest},
		{"a base manifest that is not one", func(r *refresh.ReadPatchRequest) { r.BaseManifest = []byte("{}") }, refresh.ErrIncompatibleDataset},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			req := refresh.ReadPatchRequest{Source: src, BaseManifest: base, PatchDir: dir, Prefix: []byte("f/")}
			tc.edit(&req)
			if _, _, err := refresh.ReadPatch(context.Background(), req); !errors.Is(err, tc.want) {
				t.Fatalf("ReadPatch: %v, want %v", err, tc.want)
			}
			if entries, err := os.ReadDir(dir); err != nil || len(entries) > 0 {
				t.Fatalf("the patch directory holds %v (%v), want nothing", entries, err)
			}
		})
	}
}

// TestCheckPatchBase admits a snapshot a patch of a read of its prefix is
// applied to, and refuses one ApplyPatch refuses every such patch of: one
// whose listing excluded a key the read would restate. A prefix ReadPatch
// refuses is refused as it refuses it.
func TestCheckPatchBase(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	first := initialDigest(t, ds)
	p, _, dir := readPatch(t, openSource(t, root), ds, first, "f/")
	if err := refresh.CheckPatchBase(baseManifest(t, ds, first), p.Prefix); err != nil {
		t.Fatalf("CheckPatchBase: %v, want nil", err)
	}
	if err := refresh.CheckPatchBase(baseManifest(t, ds, first), []byte(strings.Repeat("d/", reader.ManifestKeyBytes/2+1))); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Fatalf("CheckPatchBase of a long prefix: %v, want listing.ErrInvalidRequest", err)
	}

	editSwath(t, ds, func(swath map[string]any) { swath["coverage"].(map[string]any)["exclusions"] = []string{"f/g/"} })
	excluded := initialDigest(t, ds)
	p.BaseManifestSHA256 = excluded
	if _, err := refresh.ApplyPatch(context.Background(), applyRequest(ds, excluded, p, dir)); !errors.Is(err, refresh.ErrIncompatibleDataset) {
		t.Fatalf("ApplyPatch: %v, want ErrIncompatibleDataset", err)
	}
	if err := refresh.CheckPatchBase(baseManifest(t, ds, excluded), p.Prefix); !errors.Is(err, refresh.ErrIncompatibleDataset) {
		t.Fatalf("CheckPatchBase: %v, want ErrIncompatibleDataset", err)
	}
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
