// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package refresh_test

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"maps"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"syscall"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/command"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/reader/view"
	"github.com/varveio/swath/refresh"
	"github.com/varveio/swath/source"
)

// lock takes every permission from each name below root until the test
// ends, so that a listing cannot read it; mode, when not zero, is the mode
// it gets instead.
func lock(t *testing.T, root string, mode os.FileMode, names ...string) {
	t.Helper()
	if os.Getuid() == 0 {
		t.Skip("root reads a directory without permission")
	}
	for _, name := range names {
		p := filepath.Join(root, filepath.FromSlash(name))
		if err := os.Chmod(p, mode); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { os.Chmod(p, 0o755) })
	}
}

func unlock(t *testing.T, root string, names ...string) {
	t.Helper()
	for _, name := range names {
		if err := os.Chmod(filepath.Join(root, filepath.FromSlash(name)), 0o755); err != nil {
			t.Fatal(err)
		}
	}
}

// countOnly makes the listing in ds one that records its unreadable
// entries by their count alone, as one written before listings recorded
// their places (coverage.unread).
func countOnly(t *testing.T, ds string) {
	t.Helper()
	editManifest(t, ds, func(ext map[string]any) { delete(ext["coverage"].(map[string]any), "unread") })
}

// listIncomplete lists root, which holds entries that cannot be read, as
// listTree does: the listing is committed and exits 3.
func listIncomplete(t *testing.T, root string) string {
	t.Helper()
	ds := filepath.Join(t.TempDir(), "ds")
	r, err := command.List(context.Background(), command.ListOptions{Source: root, Output: ds, PartMaxRows: 3, Stdout: io.Discard, Stderr: io.Discard})
	if err == nil || r.ExitCode != 3 {
		t.Fatalf("swath list %s: %v (%+v), want an incomplete listing", root, err, r)
	}
	return ds
}

// preparePartial refreshes prefix with AllowUnread and fails the test on
// error.
func preparePartial(t *testing.T, src *source.Source, ds, base, prefix string) refresh.Result {
	t.Helper()
	res, err := refresh.Prepare(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: base, Prefix: []byte(prefix), AllowUnread: true})
	if err != nil {
		t.Fatalf("Prepare %s with AllowUnread: %v", prefix, err)
	}
	return res
}

// unreadOf describes the places a range records: "key reason", or
// "truncated N" for places it counts alone.
func unreadOf(r reader.RefreshedRange) []string {
	var out []string
	for _, u := range r.Unread {
		out = append(out, string(u.Key)+" "+string(u.Reason))
	}
	if r.UnreadTruncated {
		n := "?"
		if r.Unreadable != nil {
			n = fmt.Sprint(*r.Unreadable)
		}
		out = append(out, "truncated "+n)
	}
	return out
}

// recorded describes every range of version that records places, as
// "start: places".
func recorded(t *testing.T, ds, version string) []string {
	t.Helper()
	var out []string
	for _, r := range openDataset(t, ds, version).Metadata().RefreshedRanges {
		if r.Partial() {
			out = append(out, fmt.Sprintf("%q: %s", r.StartKey, strings.Join(unreadOf(r), ", ")))
		}
	}
	return out
}

// gapsOf describes inv's Gaps for a question: its places' keys and
// classes, and "unlocated" when it says so.
func gapsOf(t *testing.T, inv *view.Inventory, key string, subtree bool) string {
	t.Helper()
	g, err := inv.Gaps([]byte(key), subtree)
	if err != nil {
		t.Fatalf("Gaps %q: %v", key, err)
	}
	var out []string
	for _, u := range g.Unread {
		class := "no class"
		for _, c := range []error{listing.ErrAuth, listing.ErrUnavailable, listing.ErrNotDirectory, listing.ErrUnsupported, listing.ErrOtherDevice} {
			if errors.Is(u.Reason, c) {
				class = c.Error()
			}
		}
		out = append(out, fmt.Sprintf("%s (%s)", u.Key, class))
	}
	if g.Unlocated {
		out = append(out, "unlocated")
	}
	if g.UnlocatedOtherDevice {
		out = append(out, "unlocated other device")
	}
	return strings.Join(out, "; ")
}

// lookupState is inv's answer for key: its state, and an unknown one's
// reason's class.
func lookupState(t *testing.T, inv *view.Inventory, key string) string {
	t.Helper()
	r, err := inv.Lookup(context.Background(), []byte(key))
	if err != nil {
		t.Fatalf("Lookup %q: %v", key, err)
	}
	if r.State == listing.LookupUnknown && errors.Is(r.Reason, listing.ErrAuth) {
		return "unknown (auth)"
	}
	return r.State.String()
}

// walkOf is a walk of prefix in inv: whether it is complete, and the
// Unread it handed on.
func walkOf(t *testing.T, inv *view.Inventory, prefix string) string {
	t.Helper()
	var unread []string
	sum, err := inv.Walk(context.Background(), listing.WalkRequest{Prefix: []byte(prefix), Workers: 1}, func(b listing.WalkBatch) error {
		for _, u := range b.Unread {
			unread = append(unread, string(u.Key))
		}
		return nil
	})
	if err != nil {
		t.Fatalf("Walk %q: %v", prefix, err)
	}
	if sum.Unread != int64(len(unread)) {
		t.Fatalf("Walk %q counts %d Unread, handed on %q", prefix, sum.Unread, unread)
	}
	return fmt.Sprintf("complete=%v unread=%q", sum.Complete, unread)
}

// TestAllowUnreadRecordsPlaces: with AllowUnread, a refresh whose listing
// could not read a directory is written: the walked range records the
// directory's key and reason, the manifest is of version 2, the Result
// returns the range as recorded, and Emit and the summary still see the
// Unread. The inventory proves the rest of the range and nothing at or
// under the directory: a lookup there is unknown with its class, a walk
// over it is incomplete and hands it on, and Gaps names it. Outside the
// refreshed range the listing's unread entries stay a count (unlocated);
// without AllowUnread the same read is refused.
func TestAllowUnreadRecordsPlaces(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	lock(t, root, 0, "p/h")
	ds := listIncomplete(t, root) // p/h/ unread: the listing's count is 1, located nowhere
	countOnly(t, ds)
	unlock(t, root, "p/h")
	lock(t, root, 0, "a/b/d")
	src := openSource(t, root)
	base := initialDigest(t, ds)

	if _, err := refresh.Prepare(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: base, Prefix: []byte("a/")}); !errors.Is(err, refresh.ErrIncompleteWalk) {
		t.Fatalf("without AllowUnread: %v, want ErrIncompleteWalk", err)
	}

	var emitted []string
	res, err := refresh.Prepare(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: base, Prefix: []byte("a/"), AllowUnread: true,
		Emit: func(b listing.WalkBatch) error {
			for _, u := range b.Unread {
				emitted = append(emitted, string(u.Key))
			}
			return nil
		}})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(emitted, []string{"a/b/d/"}) || res.Summary.Unread != 1 || res.Summary.Complete {
		t.Fatalf("Emit saw %q, summary %+v; want the directory unread and the read incomplete", emitted, res.Summary)
	}
	m := openDataset(t, ds, res.ManifestSHA256).Metadata()
	if m.Version != reader.PartialMetadataVersion || *m.Coverage.Unreadable != 1 {
		t.Fatalf("version %d, coverage %+v; want 2 and the listing's own count kept", m.Version, m.Coverage)
	}
	if got, want := recorded(t, ds, res.ManifestSHA256), []string{`"a/": a/b/d/ permission_denied`}; !slices.Equal(got, want) {
		t.Fatalf("recorded %q, want %q", got, want)
	}
	last := res.Replaced[len(res.Replaced)-1]
	if got := unreadOf(last); !slices.Equal(got, []string{"a/b/d/ permission_denied"}) {
		t.Fatalf("Result's walked range records %q", got)
	}

	inv := openVersion(t, ds, res.ManifestSHA256)
	for key, want := range map[string]string{
		"a/b/d/e": "unknown (auth)", // under the directory not read
		"a/b/d/x": "unknown (auth)",
		"a/b/d":   "present", // its own row, read in its parent
		"a/b/c":   "present",
		"a/b/x":   "absent", // the rest of the range is proven
		"a/x":     "absent",
		"p/x":     "unknown", // the listing's: unread entries a count alone
	} {
		if got := lookupState(t, inv, key); got != want {
			t.Errorf("Lookup %q: %s, want %s", key, got, want)
		}
	}
	sums, _, err := inv.Summarize(context.Background(), []listing.Target{{Key: []byte("a/b/d/x")}, {Key: []byte("a/b/d")}, {Key: []byte("a/b/x")}}, listing.SummaryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if s := sums[0]; s.State != listing.LookupUnknown || !errors.Is(s.Reason, listing.ErrAuth) || s.Complete {
		t.Errorf("Summarize a/b/d/x, under the place: %v, %v, complete %v; want unknown with the place's class", s.State, s.Reason, s.Complete)
	}
	if sums[1].State != listing.LookupPresent || sums[2].State != listing.LookupAbsent {
		t.Errorf("Summarize the place's own row and a key beside it: %v, %v; want present, absent", sums[1].State, sums[2].State)
	}
	for prefix, want := range map[string]string{
		"a/":     `complete=false unread=["a/b/d/"]`,
		"a/b/":   `complete=false unread=["a/b/d/"]`,
		"a/b/d/": `complete=false unread=["a/b/d/"]`,
		"a/w/":   `complete=true unread=[]`,
	} {
		if got := walkOf(t, inv, prefix); got != want {
			t.Errorf("Walk %q: %s, want %s", prefix, got, want)
		}
	}
	for _, tc := range []struct {
		key     string
		subtree bool
		want    string
	}{
		{"a/", true, "a/b/d/ (listing: not authorized)"},
		{"a/b/d/e", false, "a/b/d/ (listing: not authorized)"},
		{"a/b/d", false, "a/b/d/ (listing: not authorized)"},
		{"a/w/", true, ""},
		{"a/b/c", false, ""},
		{"p/", true, "unlocated"},
		{"", true, "a/b/d/ (listing: not authorized); unlocated"},
	} {
		if got := gapsOf(t, inv, tc.key, tc.subtree); got != tc.want {
			t.Errorf("Gaps %q subtree=%v: %q, want %q", tc.key, tc.subtree, got, tc.want)
		}
	}
}

// TestCompleteRefreshClearsPlaces: a later complete read of the walked
// prefix supersedes the places an earlier one recorded, and a manifest
// with no partial range is of version 1 again; a refresh elsewhere, with
// or without AllowUnread, keeps them.
func TestCompleteRefreshClearsPlaces(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	src := openSource(t, root)
	lock(t, root, 0, "a/b/d")

	r1 := preparePartial(t, src, ds, initialDigest(t, ds), "a/")
	r2 := prepare(t, src, ds, r1.ManifestSHA256, "p/")
	if got := recorded(t, ds, r2.ManifestSHA256); !slices.Equal(got, []string{`"a/": a/b/d/ permission_denied`}) {
		t.Fatalf("a refresh elsewhere recorded %q, want the earlier place kept", got)
	}
	if v := openDataset(t, ds, r2.ManifestSHA256).Metadata().Version; v != reader.PartialMetadataVersion {
		t.Fatalf("version %d with a partial range kept", v)
	}

	unlock(t, root, "a/b/d")
	r3 := prepare(t, src, ds, r2.ManifestSHA256, "a/b/d/")
	if got := recorded(t, ds, r3.ManifestSHA256); got != nil {
		t.Fatalf("after a complete read of the directory: %q", got)
	}
	if m := openDataset(t, ds, r3.ManifestSHA256).Metadata(); m.Version != reader.MetadataVersion {
		t.Fatalf("version %d with no partial range, want 1", m.Version)
	}
	inv := openVersion(t, ds, r3.ManifestSHA256)
	if got := lookupState(t, inv, "a/b/d/x"); got != "absent" {
		t.Fatalf("Lookup a/b/d/x after the complete read: %s", got)
	}
}

// TestLookupAboveKeepsPlace: a directory restated by its lookup, above a
// later refresh's prefix, does not erase the place an earlier read
// recorded there. "a/b/" can be entered but not read: a refresh of "a/"
// records it. Then it can be read again (a lookup on the way to a prefix
// opens it on some systems), and a refresh of "a/b/d/" restates "a/b/" by
// its lookup. What else lies under "a/b/" ("a/b/c") was read by neither
// refresh and is still not proven, and Gaps names the place for it, while
// the walked "a/b/d/" is proven whole.
func TestLookupAboveKeepsPlace(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	src := openSource(t, root)
	lock(t, root, 0o311, "a/b")

	r1 := preparePartial(t, src, ds, initialDigest(t, ds), "a/")
	unlock(t, root, "a/b")
	r2 := prepare(t, src, ds, r1.ManifestSHA256, "a/b/d/")
	inv := openVersion(t, ds, r2.ManifestSHA256)
	for key, want := range map[string]string{
		"a/b/c":   "unknown (auth)", // on disk, not read by either refresh
		"a/b/x":   "unknown (auth)",
		"a/b/d/e": "present",
		"a/b/d/x": "absent",
		"a/x":     "absent",
	} {
		if got := lookupState(t, inv, key); got != want {
			t.Errorf("Lookup %q: %s, want %s", key, got, want)
		}
	}
	for _, tc := range []struct {
		key     string
		subtree bool
		want    string
	}{
		{"a/b/c", false, "a/b/ (listing: not authorized)"},
		{"a/b/", true, "a/b/ (listing: not authorized)"},
		{"a/b/d/", true, ""},
		{"a/b/d/e", false, ""},
		{"a/w/", true, ""},
	} {
		if got := gapsOf(t, inv, tc.key, tc.subtree); got != tc.want {
			t.Errorf("Gaps %q subtree=%v: %q, want %q", tc.key, tc.subtree, got, tc.want)
		}
	}
	if got := walkOf(t, inv, "a/b/d/"); got != `complete=true unread=[]` {
		t.Errorf("Walk a/b/d/: %s", got)
	}
	if got := walkOf(t, inv, "a/b/"); got != `complete=false unread=["a/b/"]` {
		t.Errorf("Walk a/b/: %s", got)
	}
}

// TestPlaceBoundary: a place not read leaves out what is at or under its
// own name, never a sibling whose name begins with it: "a/foo/" leaves out
// nothing of "a/foobar/" or "a/foo.txt".
func TestPlaceBoundary(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, "a/foo/", "a/foo/in", "a/foobar/", "a/foobar/x", "a/foo.txt", "a/fo")
	ds := listTree(t, root)
	src := openSource(t, root)
	lock(t, root, 0, "a/foo")

	res := preparePartial(t, src, ds, initialDigest(t, ds), "a/")
	inv := openVersion(t, ds, res.ManifestSHA256)
	for key, want := range map[string]string{
		"a/foo/in":   "unknown (auth)",
		"a/foobar/x": "present",
		"a/foobar/y": "absent",
		"a/foobar":   "present",
		"a/foo.txt":  "present",
		"a/foo.tx":   "absent",
		"a/fo":       "present",
		"a/fo/x":     "absent",
	} {
		if got := lookupState(t, inv, key); got != want {
			t.Errorf("Lookup %q: %s, want %s", key, got, want)
		}
	}
	if got := walkOf(t, inv, "a/foobar/"); got != `complete=true unread=[]` {
		t.Errorf("Walk a/foobar/: %s", got)
	}
	if got := gapsOf(t, inv, "a/foobar/", true); got != "" {
		t.Errorf("Gaps a/foobar/: %q", got)
	}
	if got := gapsOf(t, inv, "a/foo", false); got != "a/foo/ (listing: not authorized)" {
		t.Errorf("Gaps a/foo: %q", got)
	}
	// A local subtree is a directory's key: "a/foo" as a prefix would
	// also hold "a/foobar/".
	if _, err := inv.Gaps([]byte("a/foo"), true); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Errorf("Gaps of the subtree a/foo: %v, want listing.ErrInvalidRequest", err)
	}
}

// TestUnreadBound: a read that could not read more places than a range
// lists records their count alone (unread_truncated), as does one whose
// places would pass the manifest's budget for them; any key of that range
// may then be missing: unknown, and Gaps unlocated there, with the
// Evidence's Unlocated unknown.
func TestUnreadBound(t *testing.T) {
	for _, tc := range []struct {
		name  string
		bound func()
	}{
		{"count", func() { *refresh.MaxUnreadListed = 2 }},
		{"bytes", func() { *refresh.MaxUnreadBytes = 100 }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			listed, bytes := *refresh.MaxUnreadListed, *refresh.MaxUnreadBytes
			t.Cleanup(func() { *refresh.MaxUnreadListed, *refresh.MaxUnreadBytes = listed, bytes })
			tc.bound()

			root := filepath.Join(t.TempDir(), "tree")
			mk(t, root, baseTree...)
			mk(t, root, "a/l1/", "a/l2/", "a/l3/")
			ds := listTree(t, root)
			src := openSource(t, root)
			lock(t, root, 0, "a/l1", "a/l2", "a/l3")

			res := preparePartial(t, src, ds, initialDigest(t, ds), "a/")
			if got := recorded(t, ds, res.ManifestSHA256); !slices.Equal(got, []string{`"a/": truncated 3`}) {
				t.Fatalf("recorded %q, want the count alone", got)
			}
			inv := openVersion(t, ds, res.ManifestSHA256)
			if got := lookupState(t, inv, "a/x"); got != "unknown" {
				t.Errorf("Lookup a/x: %s, want unknown", got)
			}
			if got := gapsOf(t, inv, "a/w/", true); got != "unlocated" {
				t.Errorf("Gaps a/w/: %q, want unlocated", got)
			}
			if got := gapsOf(t, inv, "p/", true); got != "" {
				t.Errorf("Gaps p/ of a complete listing: %q", got)
			}
			r, err := inv.Lookup(context.Background(), []byte("a/x"))
			if err != nil || r.Evidence.Unlocated != nil {
				t.Errorf("Lookup a/x Evidence %+v, %v; want Unlocated unknown", r.Evidence, err)
			}
			// Outside the range: its own answer stands, but no scope that
			// holds "a/" has zero unlocated entries.
			r, err = inv.Lookup(context.Background(), []byte("p/x"))
			e := r.Evidence
			holdsRange := strings.HasPrefix("a/", string(e.Scope))
			if err != nil || r.State != listing.LookupAbsent || holdsRange && e.Unlocated != nil && *e.Unlocated == 0 {
				t.Errorf("Lookup p/x: %v, Evidence scope %q unlocated %v, %v; want absent, and no scope holding a/ with Unlocated 0", r.State, e.Scope, e.Unlocated, err)
			}
		})
	}
}

// TestUnreadOverCountOnlyBase: a base whose listing counts unread entries
// without locating them keeps its count, and neither loses nor gains
// places outside the refreshed range: a partial refresh of "a/" records
// only its own place, the listing's "p/" stays unlocated, and a later
// complete refresh of "p/" locates nothing there and keeps "a/"'s place.
func TestUnreadOverCountOnlyBase(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	lock(t, root, 0, "p/h", "f/sub")
	ds := listIncomplete(t, root)
	countOnly(t, ds)
	unlock(t, root, "p/h", "f/sub")
	src := openSource(t, root)
	lock(t, root, 0, "a/b/d")

	r1 := preparePartial(t, src, ds, initialDigest(t, ds), "a/")
	r2 := prepare(t, src, ds, r1.ManifestSHA256, "p/")
	if got := recorded(t, ds, r2.ManifestSHA256); !slices.Equal(got, []string{`"a/": a/b/d/ permission_denied`}) {
		t.Fatalf("recorded %q", got)
	}
	m := openDataset(t, ds, r2.ManifestSHA256).Metadata()
	if *m.Coverage.Unreadable != 2 || *m.Coverage.Complete {
		t.Fatalf("coverage %+v; want the listing's count of 2 kept", m.Coverage)
	}
	inv := openVersion(t, ds, r2.ManifestSHA256)
	for _, tc := range []struct {
		key  string
		want string
	}{
		{"p/", ""},
		{"f/", "unlocated"},
		{"a/", "a/b/d/ (listing: not authorized)"},
		{"", "a/b/d/ (listing: not authorized); unlocated"},
	} {
		if got := gapsOf(t, inv, tc.key, true); got != tc.want {
			t.Errorf("Gaps %q: %q, want %q", tc.key, got, tc.want)
		}
	}
	if got := lookupState(t, inv, "p/h/x"); got != "absent" {
		t.Errorf("Lookup p/h/x after its complete refresh: %s", got)
	}
}

// TestDuFromPartialSnapshot: swath du --from-dataset of a listing whose
// current snapshot holds a partial refreshed range prints its totals and
// exits 3 (incomplete), as of a listing that could not read some entries,
// whatever the listing's own coverage says, unknown included; its dataset
// line and rows say partial, never complete. swath show reads the
// snapshot and gives the same verdict.
func TestDuFromPartialSnapshot(t *testing.T) {
	for _, base := range []string{"complete", "coverage unknown"} {
		t.Run(base, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "tree")
			mk(t, root, baseTree...)
			ds := listTree(t, root)
			if base == "coverage unknown" {
				editManifest(t, ds, func(ext map[string]any) { delete(ext["coverage"].(map[string]any), "complete") })
			}
			src := openSource(t, root)
			lock(t, root, 0, "a/b/d")
			res := preparePartial(t, src, ds, initialDigest(t, ds), "a/")

			run := func(args ...string) (int, string, string) {
				var stdout, stderr strings.Builder
				code := command.Main(context.Background(), "swath", args, &stdout, &stderr)
				return code, stdout.String(), stderr.String()
			}
			if code, _, stderr := run("du", "--from-dataset", ds, "--format", "tsv"); base == "complete" && code != 0 {
				t.Fatalf("the complete listing: exit %d\n%s", code, stderr)
			}
			if err := refresh.SetCurrent(context.Background(), ds, res.ManifestSHA256, ""); err != nil {
				t.Fatal(err)
			}
			code, _, stderr := run("du", "--from-dataset", ds, "--format", "tsv")
			if code != 3 || !strings.Contains(stderr, "did not read some places") || strings.Contains(stderr, "; complete") || strings.Contains(stderr, "coverage unknown") {
				t.Fatalf("the partial snapshot: exit %d, want 3 and partial\n%s", code, stderr)
			}
			code, stdout, _ := run("du", "--from-dataset", ds, "--format", "jsonl")
			if code != 3 || !strings.Contains(stdout, `"complete":false`) || strings.Contains(stdout, `"complete":true`) || strings.Contains(stdout, `"complete":null`) {
				t.Fatalf("the partial snapshot's rows: exit %d\n%s", code, stdout)
			}
			code, stdout, stderr = run("show", ds)
			if code != 0 || !strings.Contains(strings.SplitN(stdout, "\n", 2)[0], "partial: a refresh of part of the dataset did not read some places") {
				t.Fatalf("swath show of the partial snapshot: exit %d\n%s%s", code, stdout, stderr)
			}
		})
	}
}

// TestGapsUnknownBaseCoverage: a listing whose coverage does not record,
// consistently, that it read everything (no complete, or complete false
// with nothing unreadable) may lack entries Gaps cannot locate: unlocated,
// as its answers are unproven.
func TestGapsUnknownBaseCoverage(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	for name, edit := range map[string]func(map[string]any){
		"complete absent": func(ext map[string]any) { delete(ext["coverage"].(map[string]any), "complete") },
		"complete null":   func(ext map[string]any) { ext["coverage"].(map[string]any)["complete"] = nil },
		"complete false":  func(ext map[string]any) { ext["coverage"].(map[string]any)["complete"] = false },
	} {
		t.Run(name, func(t *testing.T) {
			ds := listTree(t, root)
			if got := gapsOf(t, openVersion(t, ds, initialDigest(t, ds)), "", true); got != "" {
				t.Fatalf("a complete listing: %q", got)
			}
			editManifest(t, ds, edit)
			inv := openVersion(t, ds, initialDigest(t, ds))
			if got := gapsOf(t, inv, "", true); got != "unlocated" {
				t.Errorf("Gaps of the whole listing: %q, want unlocated", got)
			}
			if got := lookupState(t, inv, "p/x"); got != "unknown" {
				t.Errorf("Lookup p/x: %s, want unknown, as Gaps says", got)
			}
		})
	}
}

// TestOtherDevicePlaceReaders: a directory on another device a refresh
// recorded (other_device) leaves out what is under it as an unread place
// does: a lookup or summary target under it is unknown with
// listing.ErrOtherDevice, a walk over it is incomplete and hands it on
// with that class, and Gaps names it; its own row stays present, and the
// rest of the range is proven.
func TestOtherDevicePlaceReaders(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	rm(t, root, "a/b/d") // under the mount: what the listing holds there is not proven gone
	editManifest(t, ds, func(ext map[string]any) {
		ext["version"] = 2
		ext["refreshed_ranges"] = []any{map[string]any{"start_key_base64": "YS8=", "end_key_base64": "YTA=",
			"listing_started_at": "2026-12-05T10:00:00Z", "listing_finished_at": "2026-12-05T10:00:01Z",
			"unread": []any{map[string]any{"key_base64": "YS9iL2Qv", "reason": "other_device"}}}}
	})
	d, err := reader.OpenDir(ctx, ds, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	inv, err := view.Open(d)
	if err != nil {
		t.Fatal(err)
	}

	for key, want := range map[string]string{"a/b/d/x": "unknown (other device)", "a/b/d": "present", "a/b/x": "absent"} {
		r, err := inv.Lookup(ctx, []byte(key))
		got := r.State.String()
		if r.State == listing.LookupUnknown && errors.Is(r.Reason, listing.ErrOtherDevice) {
			got = "unknown (other device)"
		}
		if err != nil || got != want {
			t.Errorf("Lookup %q: %s, %v; want %s", key, got, err, want)
		}
	}
	sums, _, err := inv.Summarize(ctx, []listing.Target{{Key: []byte("a/b/d/x")}, {Key: []byte("a/b/d/"), Subtree: true}}, listing.SummaryOptions{})
	if err != nil || !errors.Is(sums[0].Reason, listing.ErrOtherDevice) || sums[1].Complete {
		t.Errorf("Summarize under the mount: %+v, %+v, %v", sums[0], sums[1], err)
	}
	var reasons []error
	sum, err := inv.Walk(ctx, listing.WalkRequest{Prefix: []byte("a/"), Workers: 1}, func(b listing.WalkBatch) error {
		for _, u := range b.Unread {
			reasons = append(reasons, u.Reason)
		}
		return nil
	})
	if err != nil || sum.Complete || len(reasons) != 1 || !errors.Is(reasons[0], listing.ErrOtherDevice) {
		t.Errorf("Walk a/: %+v, Unread %v, %v; want incomplete with the mount handed on", sum, reasons, err)
	}
	if got := gapsOf(t, inv, "a/b/", true); got != "a/b/d/ (listing: on another device)" {
		t.Errorf("Gaps a/b/: %q", got)
	}
	if got := gapsOf(t, inv, "a/w/", true); got != "" {
		t.Errorf("Gaps a/w/: %q", got)
	}
}

// TestEvidenceOutOfScope: a lookup outside a prefix-scoped inventory's
// scope is out of scope, and its evidence claims no coverage of the key,
// though the listing is complete and a refreshed range in the scope holds
// places counted alone.
func TestEvidenceOutOfScope(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	dir, err := os.OpenFile(root, os.O_RDONLY|syscall.O_DIRECTORY|syscall.O_NOFOLLOW, 0)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	ds := filepath.Join(t.TempDir(), "ds")
	if r, err := command.List(ctx, command.ListOptions{Root: &command.HeldRoot{Dir: dir, URI: "file:///tree", Prefix: "p/"}, Output: ds, Stdout: io.Discard, Stderr: io.Discard}); err != nil {
		t.Fatalf("swath list: %v (%+v)", err, r)
	}
	editManifest(t, ds, func(ext map[string]any) {
		ext["coverage"].(map[string]any)["filters"] = []any{} // a complete listing of the scope
		ext["version"] = 2
		ext["refreshed_ranges"] = []any{map[string]any{"start_key_base64": "cC9hLw==", "end_key_base64": "cC9hMA==", // p/a/ to p/a0
			"listing_started_at": "2026-12-05T10:00:00Z", "listing_finished_at": "2026-12-05T10:00:01Z",
			"unread_truncated": true, "unreadable": 2}}
	})
	d, err := reader.OpenDir(ctx, ds, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	inv, err := view.Open(d)
	if err != nil {
		t.Fatal(err)
	}

	if got := lookupState(t, inv, "p/zz"); got != "absent" {
		t.Fatalf("Lookup p/zz: %s, want absent from a complete listing", got)
	}
	r, err := inv.Lookup(ctx, []byte("q/x"))
	e := r.Evidence
	if err != nil || !errors.Is(r.Reason, listing.ErrOutOfScope) || bytes.HasPrefix([]byte("q/x"), e.Scope) && e.Unlocated != nil && *e.Unlocated == 0 {
		t.Errorf("Lookup q/x: %v %v, evidence scope %q unlocated %v, %v; want out of scope, claiming no coverage of q/x", r.State, r.Reason, e.Scope, e.Unlocated, err)
	}
}

// TestOpenRefusesPlaceOutsideItsRange: a reader refuses a refreshed range
// whose unread place leaves out none of its keys, which would let a walk
// of the range call itself complete: on a local listing "a/m" leaves out
// "a/m" and what is under "a/m/", no key of ["a/mx", "a/my").
func TestOpenRefusesPlaceOutsideItsRange(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	editManifest(t, ds, func(ext map[string]any) {
		ext["version"] = 2
		ext["refreshed_ranges"] = []any{map[string]any{"start_key_base64": "YS9teA==", "end_key_base64": "YS9teQ==", // a/mx to a/my
			"listing_started_at": "2026-12-05T10:00:00Z", "listing_finished_at": "2026-12-05T10:00:01Z",
			"unread": []any{map[string]any{"key_base64": "YS9t", "reason": "other_device"}}}} // a/m
	})
	if d, err := reader.OpenDir(context.Background(), ds, seekparquet.OpenOptions{}); !errors.Is(err, reader.ErrMetadata) {
		if err == nil {
			d.Close()
		}
		t.Fatalf("reader.OpenDir: %v, want its metadata refused", err)
	}
}

// TestAllowOtherDeviceRefusesUnread: a refresh with AllowOtherDevice alone
// that meets a directory it cannot read is refused with ErrIncompleteWalk
// and installs nothing: the dataset directory is as it was, but for an
// empty patches/, where a refresh stages its parts.
func TestAllowOtherDeviceRefusesUnread(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	src := openSource(t, root)
	lock(t, root, 0, "a/b")
	before := treeOf(t, ds)

	_, err := refresh.Prepare(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds), Prefix: []byte("a/"), AllowOtherDevice: true})
	if !errors.Is(err, refresh.ErrIncompleteWalk) {
		t.Fatalf("Prepare a/ with AllowOtherDevice over an unreadable a/b: %v, want ErrIncompleteWalk", err)
	}
	after := slices.DeleteFunc(treeOf(t, ds), func(p string) bool { return p == "patches" })
	if !slices.Equal(after, before) {
		t.Fatalf("the dataset directory changed: %q, was %q", after, before)
	}
}

// treeOf is every path under dir, relative to it, in walk order.
func treeOf(t *testing.T, dir string) []string {
	t.Helper()
	var out []string
	err := filepath.WalkDir(dir, func(p string, _ os.DirEntry, err error) error {
		if err != nil {
			return err
		}
		rel, _ := filepath.Rel(dir, p)
		out = append(out, rel)
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	return out
}

// TestGapsTruncatedMounts: a refreshed range whose places were too many to
// record and that counts 0 entries it could not read held only
// directories on another device: Gaps reports them unlocated as such, not
// as unread entries, while nothing under the range is proven. A range
// with a count of entries it could not read, or none, is unlocated
// unread.
func TestGapsTruncatedMounts(t *testing.T) {
	for _, tc := range []struct {
		name  string
		count any // the range's unreadable, or nil for none
		want  string
	}{
		{"count 0", 0, "unlocated other device"},
		{"count 2", 2, "unlocated"},
		{"no count", nil, "unlocated"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "tree")
			mk(t, root, baseTree...)
			ds := listTree(t, root)
			rm(t, root, "a/b/d") // under some mount: not proven gone
			editManifest(t, ds, func(ext map[string]any) {
				r := map[string]any{"start_key_base64": "YS8=", "end_key_base64": "YTA=", // a/ to a0
					"listing_started_at": "2026-12-05T10:00:00Z", "listing_finished_at": "2026-12-05T10:00:01Z", "unread_truncated": true}
				if tc.count != nil {
					r["unreadable"] = tc.count
				}
				ext["version"], ext["refreshed_ranges"] = 2, []any{r}
			})
			d, err := reader.OpenDir(context.Background(), ds, seekparquet.OpenOptions{})
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()
			inv, err := view.Open(d)
			if err != nil {
				t.Fatal(err)
			}

			if got := gapsOf(t, inv, "a/b/", true); got != tc.want {
				t.Errorf("Gaps a/b/: %q, want %q", got, tc.want)
			}
			if got := gapsOf(t, inv, "p/", true); got != "" {
				t.Errorf("Gaps p/, outside the range: %q", got)
			}
			if got := lookupState(t, inv, "a/b/x"); !strings.HasPrefix(got, "unknown") {
				t.Errorf("Lookup a/b/x: %s, want unknown", got)
			}
			if got := walkOf(t, inv, "a/b/"); !strings.HasPrefix(got, "complete=false") {
				t.Errorf("Walk a/b/: %s, want incomplete", got)
			}
		})
	}
}

// TestRefreshRefusesBaseWithPlaceOutsideItsRange: a base snapshot whose
// range records a place that leaves out none of its keys, by the local
// key form ("a/m" leaves out "a/m" and what is under "a/m/", no key of
// ["a/mx", "a/my")), is refused before a refresh of another prefix could
// drop the place and publish a complete snapshot of version 1.
func TestRefreshRefusesBaseWithPlaceOutsideItsRange(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	src := openSource(t, root)
	r1 := prepare(t, src, ds, initialDigest(t, ds), "p/")

	snapshots, err := filepath.Glob(filepath.Join(ds, "manifests", "*"+r1.ManifestSHA256+"*"))
	if err != nil || len(snapshots) != 1 {
		t.Fatalf("the snapshot's manifest: %q, %v", snapshots, err)
	}
	b := editManifestAt(t, snapshots[0], func(ext map[string]any) {
		ext["version"] = 2
		ext["refreshed_ranges"] = []any{map[string]any{"start_key_base64": "YS9teA==", "end_key_base64": "YS9teQ==", // a/mx to a/my
			"listing_started_at": "2026-12-05T10:00:00Z", "listing_finished_at": "2026-12-05T10:00:01Z",
			"unread": []any{map[string]any{"key_base64": "YS9t", "reason": "other_device"}}}} // a/m
	})
	sum := sha256.Sum256(b)
	digest := hex.EncodeToString(sum[:])
	if err := os.Rename(snapshots[0], strings.Replace(snapshots[0], r1.ManifestSHA256, digest, 1)); err != nil {
		t.Fatal(err)
	}

	_, err = refresh.Prepare(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: digest, Prefix: []byte("p/")})
	if !errors.Is(err, reader.ErrMetadata) {
		t.Fatalf("Prepare over the base: %v, want its metadata refused", err)
	}
}

// TestGapsTwoTruncatedRanges: a question that reads keys of a range of
// unrecorded mounts (a count of 0) and of a range of unrecorded places it
// could not read (a count of 1) reports both, each whatever the other.
func TestGapsTwoTruncatedRanges(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	editManifest(t, ds, func(ext map[string]any) {
		at := map[string]any{"listing_started_at": "2026-12-05T10:00:00Z", "listing_finished_at": "2026-12-05T10:00:01Z", "unread_truncated": true}
		a := maps.Clone(at)
		a["start_key_base64"], a["end_key_base64"], a["unreadable"] = "YS8=", "YTA=", 0 // a/ to a0
		p := maps.Clone(at)
		p["start_key_base64"], p["end_key_base64"], p["unreadable"] = "cC8=", "cDA=", 1 // p/ to p0
		ext["version"], ext["refreshed_ranges"] = 2, []any{a, p}
	})
	d, err := reader.OpenDir(context.Background(), ds, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	inv, err := view.Open(d)
	if err != nil {
		t.Fatal(err)
	}
	for key, want := range map[string]string{"": "unlocated; unlocated other device", "a/": "unlocated other device", "p/": "unlocated"} {
		if got := gapsOf(t, inv, key, true); got != want {
			t.Errorf("Gaps %q: %q, want %q", key, got, want)
		}
	}
}

// openListing opens the inventory of the listing in ds as first written.
func openListing(t *testing.T, ds string) (*view.Inventory, reader.Metadata) {
	t.Helper()
	d, err := reader.OpenDir(context.Background(), ds, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	inv, err := view.Open(d)
	if err != nil {
		t.Fatal(err)
	}
	return inv, d.Metadata()
}

// TestListingRecordsPlaces: a listing that could not read a directory
// records where (coverage.unread) beside its count, in a manifest of
// version 1, and readers prove the rest of its scope as a complete
// listing's: a key under the place is unknown, with its class, a key
// outside every place absent, a walk over it incomplete with the place
// handed on and one beside it complete, and Gaps names the place and
// reports nothing unlocated. Without the list (a listing written before
// listings recorded it) the same dataset proves nothing absent.
func TestListingRecordsPlaces(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	lock(t, root, 0, "a/b")
	ds := listIncomplete(t, root)

	inv, m := openListing(t, ds)
	c := m.Coverage
	if m.Version != reader.MetadataVersion || c.UnreadTruncated || *c.Unreadable != 1 || len(c.Unread) != 1 ||
		string(c.Unread[0].Key) != "a/b/" || c.Unread[0].Reason != reader.UnreadPermissionDenied {
		t.Fatalf("version %d, coverage unread %+v truncated %v unreadable %v; want version 1 and a/b/ permission_denied", m.Version, c.Unread, c.UnreadTruncated, *c.Unreadable)
	}
	for key, want := range map[string]string{"a/b/c": "unknown (auth)", "a/b/x": "unknown (auth)", "a/b": "present", "a/x": "absent", "a/b.txt": "absent", "p/zz": "absent"} {
		if got := lookupState(t, inv, key); got != want {
			t.Errorf("Lookup %q: %s, want %s", key, got, want)
		}
	}
	r, err := inv.Lookup(context.Background(), []byte("p/zz"))
	if err != nil || r.Evidence.Unlocated == nil || *r.Evidence.Unlocated != 0 {
		t.Errorf("Lookup p/zz evidence %+v, %v; want Unlocated 0", r.Evidence, err)
	}
	for key, want := range map[string]string{"": "a/b/ (listing: not authorized)", "a/": "a/b/ (listing: not authorized)", "a/b/": "a/b/ (listing: not authorized)", "p/": ""} {
		if got := gapsOf(t, inv, key, true); got != want {
			t.Errorf("Gaps %q: %q, want %q", key, got, want)
		}
	}
	if got := walkOf(t, inv, "a/"); got != `complete=false unread=["a/b/"]` {
		t.Errorf("Walk a/: %s", got)
	}
	if got := walkOf(t, inv, "p/"); got != `complete=true unread=[]` {
		t.Errorf("Walk p/: %s", got)
	}
	sums, _, err := inv.Summarize(context.Background(), []listing.Target{{Key: []byte("p/"), Subtree: true}, {Key: []byte("a/"), Subtree: true}}, listing.SummaryOptions{})
	if err != nil || !sums[0].Complete || sums[1].Complete {
		t.Errorf("Summarize p/ and a/: complete %v and %v, %v; want p/ alone", sums[0].Complete, sums[1].Complete, err)
	}

	// The same listing without its places: the count alone, as before.
	countOnly(t, ds)
	inv, _ = openListing(t, ds)
	if got := lookupState(t, inv, "p/zz"); got != "unknown" {
		t.Errorf("Lookup p/zz without the places: %s, want unknown", got)
	}
	if got := gapsOf(t, inv, "p/", true); got != "unlocated" {
		t.Errorf("Gaps p/ without the places: %q, want unlocated", got)
	}
}

// TestRefreshOverListingPlaces: a refresh proves the keys it reads again,
// whatever the listing could not read: a refresh of "a/b/d/" under the
// listing's place "a/b/" restates "a/b" by its lookup and proves
// "a/b/d/" whole, while the rest of "a/b/" stays unknown; a refresh of
// "a/b/" itself supersedes the place. The listing's coverage is carried
// unchanged, and the manifest stays of version 1.
func TestRefreshOverListingPlaces(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	lock(t, root, 0, "a/b")
	ds := listIncomplete(t, root)
	unlock(t, root, "a/b")
	src := openSource(t, root)

	r1 := prepare(t, src, ds, initialDigest(t, ds), "a/b/d/")
	d := openDataset(t, ds, r1.ManifestSHA256)
	if m := d.Metadata(); m.Version != reader.MetadataVersion || len(m.Coverage.Unread) != 1 {
		t.Fatalf("after a/b/d/: version %d, coverage unread %+v; want 1 and the listing's place", m.Version, m.Coverage.Unread)
	}
	inv := openVersion(t, ds, r1.ManifestSHA256)
	for key, want := range map[string]string{"a/b/c": "unknown (auth)", "a/b/x": "unknown (auth)", "a/b/d/x": "absent", "a/b/d/e": "present", "a/b": "present"} {
		if got := lookupState(t, inv, key); got != want {
			t.Errorf("after a/b/d/: Lookup %q: %s, want %s", key, got, want)
		}
	}
	for key, want := range map[string]string{"a/b/": "a/b/ (listing: not authorized)", "a/b/d/": ""} {
		if got := gapsOf(t, inv, key, true); got != want {
			t.Errorf("after a/b/d/: Gaps %q: %q, want %q", key, got, want)
		}
	}
	if got := walkOf(t, inv, "a/b/d/"); got != `complete=true unread=[]` {
		t.Errorf("after a/b/d/: Walk a/b/d/: %s", got)
	}

	r2 := prepare(t, src, ds, r1.ManifestSHA256, "a/b/")
	inv = openVersion(t, ds, r2.ManifestSHA256)
	for key, want := range map[string]string{"a/b/c": "present", "a/b/x": "absent", "a/x": "absent"} {
		if got := lookupState(t, inv, key); got != want {
			t.Errorf("after a/b/: Lookup %q: %s, want %s", key, got, want)
		}
	}
	if got := gapsOf(t, inv, "", true); got != "" {
		t.Errorf("after a/b/: Gaps of everything: %q, want none", got)
	}
	if got := walkOf(t, inv, ""); got != `complete=true unread=[]` {
		t.Errorf("after a/b/: Walk of everything: %s", got)
	}
}

// TestListingMountPlaces: a listing whose only places are directories on
// another device it did not enter (other_device), with nothing
// unreadable, records them: a key under one is unknown with
// listing.ErrOtherDevice, Gaps names it, and nothing is unlocated.
func TestListingMountPlaces(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	rm(t, root, "a/b/d") // under the mount: not proven gone
	editManifest(t, ds, func(ext map[string]any) {
		ext["coverage"].(map[string]any)["unread"] = []any{map[string]any{"key_base64": "YS9iL2Qv", "reason": "other_device"}} // a/b/d/
	})
	inv, m := openListing(t, ds)
	if !m.Coverage.Located() {
		t.Fatalf("coverage %+v: want located", m.Coverage)
	}
	for key, want := range map[string]string{"a/b/d/x": "unknown (other device)", "a/b/d": "present", "a/b/x": "absent"} {
		r, err := inv.Lookup(context.Background(), []byte(key))
		got := r.State.String()
		if r.State == listing.LookupUnknown && errors.Is(r.Reason, listing.ErrOtherDevice) {
			got = "unknown (other device)"
		}
		if err != nil || got != want {
			t.Errorf("Lookup %q: %s, %v; want %s", key, got, err, want)
		}
	}
	if got := gapsOf(t, inv, "a/", true); got != "a/b/d/ (listing: on another device)" {
		t.Errorf("Gaps a/: %q", got)
	}
}

// TestGapsListingTruncatedMounts: a listing that records its places by a
// count alone and counts none unreadable (past the bound, mounts only)
// reports its keys unlocated on another device, as a truncated range of
// count 0 does, and none that a refreshed range holds.
func TestGapsListingTruncatedMounts(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	editManifest(t, ds, func(ext map[string]any) {
		ext["coverage"].(map[string]any)["unread_truncated"] = true
	})
	inv, m := openListing(t, ds)
	if m.Coverage.Located() {
		t.Fatalf("coverage %+v: want not located", m.Coverage)
	}
	for _, key := range []string{"", "a/b/"} {
		if got := gapsOf(t, inv, key, true); got != "unlocated other device" {
			t.Errorf("Gaps %q: %q, want unlocated other device", key, got)
		}
	}

	src := openSource(t, root)
	res := prepare(t, src, ds, initialDigest(t, ds), "a/b/")
	if got := gapsOf(t, openVersion(t, ds, res.ManifestSHA256), "a/b/", true); got != "" {
		t.Errorf("Gaps a/b/ after its refresh: %q, want none", got)
	}
}

// TestOwnOutputExclusion: a listing whose output lies in the listed tree
// excludes it (exclusions, own_output_exclusions) and still locates what
// it does not hold. Gaps names the exclusion apart from unread places, for
// a question under, above or on it, not beside it; nothing at or under it
// is proven. A refresh of a prefix that holds it, in each mode, reads and
// proves the rest of the prefix and leaves the output's keys as they
// were: unknown, still excluded. A refresh at or under the output, or
// over another exclusion, is refused before anything is installed.
func TestOwnOutputExclusion(t *testing.T) {
	for _, mode := range []string{"strict", "AllowUnread", "AllowOtherDevice"} {
		t.Run(mode, func(t *testing.T) {
			root := filepath.Join(t.TempDir(), "tree")
			mk(t, root, append(slices.Clone(baseTree), "out/a", "out/gone", "out/keep")...)
			ds := filepath.Join(root, "out", "ds")
			listInto(t, root, ds)
			inv, m := openListing(t, ds)
			c := m.Coverage
			if !slices.Equal(c.Exclusions, []string{"out/ds/"}) || !slices.Equal(c.OwnOutputExclusions, c.Exclusions) || !c.Located() {
				t.Fatalf("coverage: exclusions %q, own %q, located %v; want out/ds/ excluded as its own, located", c.Exclusions, c.OwnOutputExclusions, c.Located())
			}
			checkOwnOutput(t, inv, "the listing")

			src := openSource(t, root)
			req := func(prefix, base string) refresh.Request {
				return refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: base, Prefix: []byte(prefix),
					AllowUnread: mode == "AllowUnread", AllowOtherDevice: mode == "AllowOtherDevice"}
			}
			for _, prefix := range []string{"out/ds/", "out/ds/data/"} {
				if _, err := refresh.Prepare(context.Background(), req(prefix, initialDigest(t, ds))); !errors.Is(err, refresh.ErrIncompatibleDataset) {
					t.Fatalf("a refresh of %s, the listing's own output: %v, want ErrIncompatibleDataset", prefix, err)
				}
			}

			rm(t, root, "out/gone")
			mk(t, root, "out/new")
			res, err := refresh.Prepare(context.Background(), req("out/", initialDigest(t, ds)))
			if err != nil {
				t.Fatalf("a refresh of out/, which holds the listing's own output: %v", err)
			}
			if res.Summary.Complete || res.Summary.Evidence.Unlocated != nil || !slices.Equal(res.LeftOut, []string{"out/ds/"}) || !res.CompleteButLeftOut {
				t.Errorf("the summary of a read that left out out/ds/: complete %v, unlocated %v, left out %q, complete but it %v; want incomplete, unlocated unknown, out/ds/ left out, complete but it",
					res.Summary.Complete, res.Summary.Evidence.Unlocated, res.LeftOut, res.CompleteButLeftOut)
			}
			got := openVersion(t, ds, res.ManifestSHA256)
			checkOwnOutput(t, got, "the refreshed version")
			for key, want := range map[string]string{"out/gone": "absent", "out/new": "present", "out/keep": "present", "out/a": "present", "out/ds/x": "unknown", "out/ds": "unknown"} {
				if state := lookupState(t, got, key); !strings.HasPrefix(state, want) {
					t.Errorf("Lookup %s after the refresh: %s, want %s", key, state, want)
				}
			}
			meta := openDataset(t, ds, res.ManifestSHA256).Metadata()
			if !slices.Equal(meta.Coverage.Exclusions, c.Exclusions) || !slices.Equal(meta.Coverage.OwnOutputExclusions, c.OwnOutputExclusions) {
				t.Errorf("the refreshed version's exclusions %q, own %q; want them unchanged", meta.Coverage.Exclusions, meta.Coverage.OwnOutputExclusions)
			}
			for _, r := range meta.RefreshedRanges {
				if bytes.Compare(r.StartKey, []byte("out/ds0")) < 0 && bytes.Compare(r.EndKey, []byte("out/ds/")) > 0 {
					t.Errorf("refreshed range %q-%q holds keys of the listing's own output", r.StartKey, r.EndKey)
				}
				if r.Partial() {
					t.Errorf("refreshed range %q-%q is partial: %+v", r.StartKey, r.EndKey, r)
				}
			}

			mk(t, root, "a/z")
			beside, err := refresh.Prepare(context.Background(), req("a/", res.ManifestSHA256))
			if err != nil {
				t.Fatalf("a refresh beside the own output: %v", err)
			}
			if !beside.Summary.Complete || beside.LeftOut != nil || beside.CompleteButLeftOut {
				t.Errorf("the summary of a read beside it: complete %v, left out %q, complete but it %v; want complete, nothing left out", beside.Summary.Complete, beside.LeftOut, beside.CompleteButLeftOut)
			}
			later := openVersion(t, ds, beside.ManifestSHA256)
			checkOwnOutput(t, later, "the version refreshed beside it")
			if state := lookupState(t, later, "out/gone"); !strings.HasPrefix(state, "absent") {
				t.Errorf("Lookup out/gone after a refresh beside it: %s, want absent", state)
			}
		})
	}
}

// TestOtherExclusionRefused: an exclusion that is not the listing's own
// output still refuses a refresh that would restate it.
func TestOtherExclusionRefused(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := filepath.Join(root, "out", "ds")
	listInto(t, root, ds)
	editManifest(t, ds, func(ext map[string]any) {
		ext["coverage"].(map[string]any)["exclusions"] = []any{"a/", "out/ds/"}
	})
	src := openSource(t, root)
	if _, err := refresh.Prepare(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds), Prefix: []byte("a/")}); !errors.Is(err, refresh.ErrIncompatibleDataset) {
		t.Fatalf("a refresh over another exclusion: %v, want ErrIncompatibleDataset", err)
	}
	assertNothingStaged(t, ds)
}

// checkOwnOutput checks what inv answers of the listing's own output,
// out/ds/: Gaps names it as excluded for a question under, above or on
// it, and nothing beside it; a lookup under it is unknown.
func checkOwnOutput(t *testing.T, inv *view.Inventory, what string) {
	t.Helper()
	for _, tc := range []struct {
		key     string
		subtree bool
		want    []string
	}{
		{"", true, []string{"out/ds/"}},
		{"out/", true, []string{"out/ds/"}},
		{"out/ds/", true, []string{"out/ds/"}},
		{"out/ds", false, []string{"out/ds/"}},
		{"out/ds/x", false, []string{"out/ds/"}},
		{"a/", true, nil},
		{"out/dt", false, nil},
	} {
		g, err := inv.Gaps([]byte(tc.key), tc.subtree)
		var got []string
		for _, k := range g.Excluded {
			got = append(got, string(k))
		}
		if err != nil || !slices.Equal(got, tc.want) || len(g.Unread) != 0 || g.Unlocated || g.UnlocatedOtherDevice {
			t.Errorf("%s: Gaps %q (subtree %v): %+v, %v; want excluded %q alone", what, tc.key, tc.subtree, g, err, tc.want)
		}
	}
	if got := lookupState(t, inv, "out/ds/x"); !strings.HasPrefix(got, "unknown") {
		t.Errorf("%s: Lookup out/ds/x: %s, want unknown", what, got)
	}
	for _, prefix := range []string{"out/ds/", ""} {
		if got := walkOf(t, inv, prefix); !strings.HasPrefix(got, "complete=false") {
			t.Errorf("%s: Walk %q: %s, want incomplete", what, prefix, got)
		}
	}
}

// TestOwnOutputBaseEvidenceRefused: a base whose refreshed range holds keys
// of the listing's own output, which no read restates, is refused rather
// than kept beside a refresh that leaves the output out, where together
// they would prove its keys absent.
func TestOwnOutputBaseEvidenceRefused(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := filepath.Join(root, "out", "ds")
	listInto(t, root, ds)
	src := openSource(t, root)
	r1 := prepare(t, src, ds, initialDigest(t, ds), "a/")
	snapshots, err := filepath.Glob(filepath.Join(ds, "manifests", "*"+r1.ManifestSHA256+"*"))
	if err != nil || len(snapshots) != 1 {
		t.Fatalf("the snapshot's manifest: %q, %v", snapshots, err)
	}
	b := editManifestAt(t, snapshots[0], func(ext map[string]any) {
		ext["refreshed_ranges"] = []any{map[string]any{"start_key_base64": "b3V0Lw==", "end_key_base64": "b3V0MA==", // out/ to out0
			"listing_started_at": "2026-12-05T10:00:00Z", "listing_finished_at": "2026-12-05T10:00:01Z"}}
	})
	sum := sha256.Sum256(b)
	digest := hex.EncodeToString(sum[:])
	if err := os.Rename(snapshots[0], strings.Replace(snapshots[0], r1.ManifestSHA256, digest, 1)); err != nil {
		t.Fatal(err)
	}
	_, err = refresh.Prepare(context.Background(), refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: digest, Prefix: []byte("out/")})
	if !errors.Is(err, refresh.ErrIncompatibleDataset) {
		t.Fatalf("a refresh over a base with evidence in the own output: %v, want ErrIncompatibleDataset", err)
	}
}

// TestOlderOneFilesystemListing: a listing kept to one filesystem that does
// not say it records its places (unread_recorded), as older ones do not,
// may have left out nested mounts anywhere: it is not located, and Gaps
// reports its keys unlocated on another device.
func TestOlderOneFilesystemListing(t *testing.T) {
	for _, recorded := range []bool{true, false} {
		root := filepath.Join(t.TempDir(), "tree")
		mk(t, root, baseTree...)
		ds := listTree(t, root)
		editManifest(t, ds, func(ext map[string]any) {
			cov := ext["coverage"].(map[string]any)
			cov["filters"] = []any{map[string]any{"filter": "one_file_system", "value": nil}}
			if !recorded {
				delete(cov, "unread_recorded")
			}
		})
		inv, m := openListing(t, ds)
		want := ""
		if !recorded {
			want = "unlocated other device"
		}
		if m.Coverage.Located() != recorded {
			t.Errorf("recorded %v: located %v", recorded, m.Coverage.Located())
		}
		if got := gapsOf(t, inv, "a/b/", true); got != want {
			t.Errorf("recorded %v: Gaps a/b/: %q, want %q", recorded, got, want)
		}
	}
}
