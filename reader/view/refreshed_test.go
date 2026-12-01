// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"runtime"
	"slices"
	"strconv"
	"strings"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// refreshedAt is the window of the fixtures' refresh of "f/".
var refreshedAt = [2]time.Time{
	time.Date(2026, 11, 12, 10, 0, 0, 0, time.UTC),
	time.Date(2026, 11, 12, 10, 0, 5, 0, time.UTC),
}

// fTree is the rows of "f/" in the fixtures' tree.
var fTree = []string{"f/", "f/sub/", "f/sub/y", "f/x"}

// gappedTree is a local tree of the keys f, a directory where the key ends
// in "/" and else a file, beside an unrefreshed directory "e/", a name
// "f.txt" that sorts between "f" and "f/", and a file "g", leaving out
// the keys in drop.
func gappedTree(f []string, drop ...string) []rec {
	var rs []rec
	for _, key := range append([]string{"e/", "e/x", "f.txt", "g"}, f...) {
		kind := "file"
		if strings.HasSuffix(key, "/") {
			kind = "dir"
		}
		if !slices.Contains(drop, key) {
			rs = append(rs, rec{key: key, kind: kind, size: ptr[int64](1), modified: ptr(base)})
		}
	}
	slices.SortFunc(rs, func(a, b rec) int { return strings.Compare(a.key, b.key) })
	return rs
}

// refreshedSnapshot writes rs as a later snapshot of a local listing that
// could not read one entry, in which "f/" was listed again (the key "f"
// and the keys under "f/", as package refresh replaces them, at
// refreshedAt), and returns its inventory.
func refreshedSnapshot(t *testing.T, rs []rec) *Inventory {
	t.Helper()
	return open(t, write(t, fixture{id: reader.LocalV1, rows: rs, ext: refreshedExt([]byte("the listing as first written"))}))
}

// refreshedExt is the extension of a later snapshot of a local listing
// that could not read one entry, whose manifest.json is initial, in which
// "f/" was listed again at refreshedAt.
func refreshedExt(initial []byte) map[string]any {
	ext := coverage(extension(reader.LocalV1), map[string]any{"complete": false, "unreadable": 1})
	sum := sha256.Sum256(initial)
	ext["initial_manifest_sha256"] = hex.EncodeToString(sum[:])
	ext["refreshed_ranges"] = []map[string]any{
		{"start_key_base64": []byte("f"), "end_key_base64": []byte("f\x00"), "listing_started_at": refreshedAt[0], "listing_finished_at": refreshedAt[1]},
		{"start_key_base64": []byte("f/"), "end_key_base64": []byte("f0"), "listing_started_at": refreshedAt[0], "listing_finished_at": refreshedAt[1]},
	}
	return ext
}

// proven checks that e proves absence over scope alone, as of the
// refresh: Unlocated 0, Scope narrowed to scope, the refresh's window.
func proven(t *testing.T, what string, e listing.Evidence, scope string) {
	t.Helper()
	if e.Unlocated == nil || *e.Unlocated != 0 || !bytes.Equal(e.Scope, []byte(scope)) {
		t.Errorf("%s: evidence over %q with %s unlocated, want %q with 0", what, e.Scope, count(e.Unlocated), scope)
	}
	if e.Started == nil || e.Finished == nil || !e.Started.Equal(refreshedAt[0]) || !e.Finished.Equal(refreshedAt[1]) {
		t.Errorf("%s: evidence %v to %v, want the refresh's window", what, e.Started, e.Finished)
	}
}

// named checks that e is a lookup's proven by the refresh's reads of its
// names alone: the listing's Scope and Unlocated, which speak for every key
// that begins with it, and the refresh's window.
func named(t *testing.T, what string, e listing.Evidence) {
	t.Helper()
	if e.Unlocated == nil || *e.Unlocated != 1 || len(e.Scope) != 0 {
		t.Errorf("%s: evidence over %q with %s unlocated, want the listing's 1 over the whole scope", what, e.Scope, count(e.Unlocated))
	}
	if e.Started == nil || e.Finished == nil || !e.Started.Equal(refreshedAt[0]) || !e.Finished.Equal(refreshedAt[1]) {
		t.Errorf("%s: evidence %v to %v, want the refresh's window", what, e.Started, e.Finished)
	}
}

// gapped checks that e is the listing's own: the whole scope, with its
// one unlocated entry.
func gapped(t *testing.T, what string, e listing.Evidence) {
	t.Helper()
	if e.Unlocated == nil || *e.Unlocated != 1 || len(e.Scope) != 0 {
		t.Errorf("%s: evidence over %q with %s unlocated, want the listing's 1 over the whole scope", what, e.Scope, count(e.Unlocated))
	}
}

func count(n *int64) string {
	if n == nil {
		return "nil"
	}
	return strconv.FormatInt(*n, 10)
}

func TestSummarizeTargetEvidenceRefreshed(t *testing.T) {
	ext := refreshedExt([]byte("the listing as first written"))
	ranges := ext["refreshed_ranges"].([]map[string]any)
	// One interval holds both the subtree and its ancestor's exact name.
	ranges[0]["end_key_base64"] = ranges[1]["end_key_base64"]
	ext["refreshed_ranges"] = ranges[:1]
	inv := open(t, write(t, fixture{id: reader.LocalV1, rows: gappedTree(fTree), ext: ext}))
	targets := []listing.Target{
		{Key: []byte("f/"), Subtree: true},
		{Key: []byte("f/x")},
		{Key: []byte("e/"), Subtree: true},
		{Subtree: true},
	}
	out, ev, err := inv.Summarize(context.Background(), targets, listing.SummaryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	proven(t, "target f/", out[0].Evidence, "f/")
	proven(t, "target f/x", out[1].Evidence, "f/x")
	want := inv.evidence()
	for i := 2; i < len(targets); i++ {
		if got := out[i].Evidence; !reflect.DeepEqual(got, want) {
			t.Errorf("target %q: evidence %+v, want listing evidence %+v", targets[i].Key, got, want)
		}
	}
	if !reflect.DeepEqual(ev, want) {
		t.Errorf("aggregate evidence %+v, want listing evidence %+v", ev, want)
	}
}

func TestSummarizeTargetEvidenceEmptyRefresh(t *testing.T) {
	inv := refreshedSnapshot(t, gappedTree(nil, "f.txt"))
	targets := []listing.Target{{Key: []byte("f/"), Subtree: true}, {Key: []byte("e/"), Subtree: true}}
	out, _, err := inv.Summarize(context.Background(), targets, listing.SummaryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if got := out[0]; got.State != listing.LookupAbsent || !got.Complete || got.Entries != 0 {
		t.Fatalf("target f/: state %v, complete %v, entries %d; want absent, complete, none", got.State, got.Complete, got.Entries)
	}
	proven(t, "empty target f/", out[0].Evidence, "f/")
}

// TestRefreshedRangeProves: in a snapshot whose listing could not read one
// entry elsewhere, the keys a complete refresh of "f/" restated are proven
// by it: a missing name under "f/" is absent, a missing directory there
// is ErrNotFound, and a walk and summary of "f/" are complete, each with
// its evidence narrowed to the question; a lookup of "f", whose names "f"
// and "f/" the refresh restated, is dated by it with the listing's Scope
// and Unlocated, since "f.txt" begins with "f". Under the unrefreshed
// "e/", and for a question that reaches keys outside the refresh (the
// root, "e/" and "f/" together), the listing's gap still applies.
func TestRefreshedRangeProves(t *testing.T) {
	ctx := context.Background()
	inv := refreshedSnapshot(t, gappedTree(fTree))
	noop := func(listing.WalkBatch) error { return nil }

	r, err := inv.Lookup(ctx, []byte("f/missing"))
	if err != nil || r.State != listing.LookupAbsent {
		t.Fatalf("Lookup f/missing: %v, %v; want absent", r.State, err)
	}
	proven(t, "Lookup f/missing", r.Evidence, "f/missing")
	r, err = inv.Lookup(ctx, []byte("e/missing"))
	if err != nil || r.State != listing.LookupUnknown || r.Reason != nil {
		t.Fatalf("Lookup e/missing: %v (%v), %v; want unknown", r.State, r.Reason, err)
	}
	gapped(t, "Lookup e/missing", r.Evidence)
	if r, err = inv.Lookup(ctx, []byte("f")); err != nil || r.State != listing.LookupPresent {
		t.Fatalf("Lookup f: %v, %v; want present", r.State, err)
	}
	named(t, "Lookup f", r.Evidence)

	if _, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte("f/nope/"), Limit: 5}); !errors.Is(err, listing.ErrNotFound) {
		t.Errorf("Page f/nope/: %v, want ErrNotFound", err)
	}
	if _, err := inv.Walk(ctx, listing.WalkRequest{Prefix: []byte("f/nope/")}, noop); !errors.Is(err, listing.ErrNotFound) {
		t.Errorf("Walk f/nope/: %v, want ErrNotFound", err)
	}
	if p, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte("e/nope/"), Limit: 5}); err != nil || len(p.Entries) != 0 {
		t.Errorf("Page e/nope/: %d entries, %v; want an empty page", len(p.Entries), err)
	}
	if s, err := inv.Walk(ctx, listing.WalkRequest{Prefix: []byte("e/nope/")}, noop); err != nil || s.Complete {
		t.Errorf("Walk e/nope/: complete %v, %v; want an incomplete empty walk", s.Complete, err)
	}

	page, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte("f/"), Limit: 1})
	if err != nil || page.Next == "" {
		t.Fatalf("Page f/: %+v, %v", page, err)
	}
	proven(t, "Page f/", page.Evidence, "f/")
	if page, err = inv.Page(ctx, listing.PageRequest{Prefix: []byte("f/"), Limit: 1, Token: page.Next}); err != nil {
		t.Fatal(err)
	}
	proven(t, "Page f/, its next page", page.Evidence, "f/")

	for _, tc := range []struct {
		prefix   string
		complete bool
	}{{"f/", true}, {"f/sub/", true}, {"e/", false}, {"", false}} {
		s, err := inv.Walk(ctx, listing.WalkRequest{Prefix: []byte(tc.prefix), Workers: 1}, noop)
		if err != nil || s.Complete != tc.complete {
			t.Errorf("Walk %q: complete %v, %v; want %v", tc.prefix, s.Complete, err, tc.complete)
			continue
		}
		if tc.complete {
			proven(t, "Walk "+tc.prefix, s.Evidence, tc.prefix)
		} else {
			gapped(t, "Walk "+tc.prefix, s.Evidence)
		}
	}

	f := listing.Target{Key: []byte("f/"), Subtree: true}
	e := listing.Target{Key: []byte("e/"), Subtree: true}
	out, ev, err := inv.Summarize(ctx, []listing.Target{f, {Key: []byte("f/x")}}, listing.SummaryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !out[0].Complete || !out[1].Complete || out[0].Entries != 2 {
		t.Errorf("Summarize f/ and f/x: complete %v and %v, %d entries under f/", out[0].Complete, out[1].Complete, out[0].Entries)
	}
	proven(t, "Summarize f/ and f/x", ev, "f/")
	out, ev, err = inv.Summarize(ctx, []listing.Target{f, e}, listing.SummaryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if !out[0].Complete || out[1].Complete {
		t.Errorf("Summarize f/ and e/: complete %v and %v, want true and false", out[0].Complete, out[1].Complete)
	}
	gapped(t, "Summarize f/ and e/", ev)
}

// TestRefreshedRangeFoundEmpty: where the refresh found "f/" gone, its
// names and keys are proven absent, "f" itself included, and its
// directory is ErrNotFound; "f.txt", which the refresh did not read, stays
// unknown.
func TestRefreshedRangeFoundEmpty(t *testing.T) {
	ctx := context.Background()
	inv := refreshedSnapshot(t, gappedTree(nil, "f.txt"))
	noop := func(listing.WalkBatch) error { return nil }

	for _, key := range []string{"f/x", "f/", "f"} {
		r, err := inv.Lookup(ctx, []byte(key))
		if err != nil || r.State != listing.LookupAbsent {
			t.Errorf("Lookup %s: %v, %v; want absent", key, r.State, err)
			continue
		}
		if key == "f" {
			named(t, "Lookup f", r.Evidence)
		} else {
			proven(t, "Lookup "+key, r.Evidence, key)
		}
	}
	r, err := inv.Lookup(ctx, []byte("f.txt"))
	if err != nil || r.State != listing.LookupUnknown {
		t.Errorf("Lookup f.txt: %v, %v; want unknown", r.State, err)
	}
	gapped(t, "Lookup f.txt", r.Evidence)

	for _, prefix := range []string{"f/", "f/sub/"} {
		if _, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte(prefix), Limit: 5}); !errors.Is(err, listing.ErrNotFound) {
			t.Errorf("Page %s: %v, want ErrNotFound", prefix, err)
		}
		if _, err := inv.Walk(ctx, listing.WalkRequest{Prefix: []byte(prefix)}, noop); !errors.Is(err, listing.ErrNotFound) {
			t.Errorf("Walk %s: %v, want ErrNotFound", prefix, err)
		}
	}

	out, ev, err := inv.Summarize(ctx, []listing.Target{{Key: []byte("f/"), Subtree: true}}, listing.SummaryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if out[0].State != listing.LookupAbsent || !out[0].Complete || out[0].Entries != 0 {
		t.Errorf("Summarize f/: %v, complete %v, %d entries; want absent, complete, none", out[0].State, out[0].Complete, out[0].Entries)
	}
	proven(t, "Summarize f/", ev, "f/")
	out, ev, err = inv.Summarize(ctx, []listing.Target{{Key: []byte("f")}, {Key: []byte("f.txt")}}, listing.SummaryOptions{})
	if err != nil {
		t.Fatal(err)
	}
	if out[0].State != listing.LookupAbsent || !out[0].Complete || out[1].State != listing.LookupUnknown || out[1].Complete {
		t.Errorf("Summarize f and f.txt: %v, complete %v and %v, complete %v; want absent and complete, unknown and not",
			out[0].State, out[0].Complete, out[1].State, out[1].Complete)
	}
	gapped(t, "Summarize f and f.txt", ev)
}

// TestRefreshedKindChange: where the refresh found "f" a file in place of
// the directory "f/", or the reverse, a lookup of either name answers
// what the refresh found, proven by it, and the directory "f/" of a file
// is ErrNotDirectory.
func TestRefreshedKindChange(t *testing.T) {
	ctx := context.Background()
	noop := func(listing.WalkBatch) error { return nil }
	lookup := func(t *testing.T, inv *Inventory, key string, want listing.LookupState, entry string) {
		t.Helper()
		r, err := inv.Lookup(ctx, []byte(key))
		if err != nil || r.State != want || want == listing.LookupPresent && string(r.Entry.Key) != entry {
			t.Errorf("Lookup %s: %v %v, %v; want %v %s", key, r.State, r.Entry, err, want, entry)
			return
		}
		if key == "f" {
			named(t, "Lookup f", r.Evidence)
		} else {
			proven(t, "Lookup "+key, r.Evidence, key)
		}
	}

	t.Run("directory to file", func(t *testing.T) {
		inv := refreshedSnapshot(t, gappedTree([]string{"f"}))
		lookup(t, inv, "f", listing.LookupPresent, "f")
		lookup(t, inv, "f/", listing.LookupAbsent, "")
		lookup(t, inv, "f/x", listing.LookupAbsent, "")
		if _, err := inv.Walk(ctx, listing.WalkRequest{Prefix: []byte("f/")}, noop); !errors.Is(err, listing.ErrNotDirectory) {
			t.Errorf("Walk f/: %v, want ErrNotDirectory", err)
		}
	})
	t.Run("file to directory", func(t *testing.T) {
		inv := refreshedSnapshot(t, gappedTree([]string{"f/", "f/x"}))
		lookup(t, inv, "f", listing.LookupPresent, "f/")
		lookup(t, inv, "f/x", listing.LookupPresent, "f/x")
		lookup(t, inv, "f/y", listing.LookupAbsent, "")
		out, _, err := inv.Summarize(ctx, []listing.Target{{Key: []byte("f")}}, listing.SummaryOptions{})
		if err != nil || !out[0].Complete {
			t.Errorf("Summarize f: complete %v, %v; want complete", out[0].Complete, err)
		}
	})
}

// TestRefreshedProofAllocation: checking that refreshed ranges prove a
// question about a key of 16,000 components allocates in proportion to the
// key, not to its length times its depth, which would be some 256 MB.
func TestRefreshedProofAllocation(t *testing.T) {
	inv := refreshedSnapshot(t, gappedTree(fTree))
	key := []byte("f/" + strings.Repeat("a/", 16000) + "x")

	held := true
	var before, after runtime.MemStats
	runtime.GC()
	runtime.ReadMemStats(&before)
	for _, subtree := range []bool{false, true} {
		held = held && inv.proves(key, subtree) && inv.evidenceOver(key, prefixRange(key)).Unlocated != nil
	}
	runtime.ReadMemStats(&after)

	if !held {
		t.Fatal("the refreshed ranges do not prove a key under f/")
	}
	if n := after.TotalAlloc - before.TotalAlloc; n > 1<<20 {
		t.Errorf("proving a key of %d bytes allocated %d bytes", len(key), n)
	}
}

// TestRefreshedContinuation: a token for "f/" issued before a refresh
// continues at the refreshed snapshot; when nothing is left on the level,
// the continuation says, as a first page would, that the directory is
// gone (ErrNotFound) or now a file (ErrNotDirectory), and is an empty
// page where it still exists.
func TestRefreshedContinuation(t *testing.T) {
	ctx := context.Background()
	before := write(t, fixture{id: reader.LocalV1, rows: gappedTree(fTree),
		ext: coverage(extension(reader.LocalV1), map[string]any{"complete": false, "unreadable": 1})})
	page, err := open(t, before).Page(ctx, listing.PageRequest{Prefix: []byte("f/"), Limit: 1})
	if err != nil || page.Next == "" || len(page.Entries) != 1 || string(page.Entries[0].Key) != "f/sub/" {
		t.Fatalf("the first page of f/: %+v, %v", page, err)
	}
	initial, err := os.ReadFile(filepath.Join(before, seekparquet.ManifestName))
	if err != nil {
		t.Fatal(err)
	}

	for _, tc := range []struct {
		name string
		f    []string
		want error
	}{
		{"deleted", nil, listing.ErrNotFound},
		{"now a file", []string{"f"}, listing.ErrNotDirectory},
		{"emptied after the token", []string{"f/", "f/sub/", "f/sub/y"}, nil},
	} {
		inv := open(t, write(t, fixture{id: reader.LocalV1, rows: gappedTree(tc.f), ext: refreshedExt(initial)}))
		next, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte("f/"), Limit: 5, Token: page.Next})
		if tc.want == nil && (err != nil || len(next.Entries) != 0) || tc.want != nil && !errors.Is(err, tc.want) {
			t.Errorf("%s: continued with %d entries, %v; want none, %v", tc.name, len(next.Entries), err, tc.want)
		}
	}
}

// TestOpenDirFollowsCurrent: view.OpenDir follows CURRENT, answering with
// the refreshed snapshot's rows and dated evidence while still honoring
// page tokens issued from the initial snapshot, and refusing a malformed
// CURRENT as ErrInvalidPage.
func TestOpenDirFollowsCurrent(t *testing.T) {
	ctx := context.Background()
	dir := write(t, fixture{
		id:   reader.LocalV1,
		rows: gappedTree(fTree),
		ext:  coverage(extension(reader.LocalV1), map[string]any{"complete": false, "unreadable": 1}),
	})
	initial, err := os.ReadFile(filepath.Join(dir, seekparquet.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	initialSum := sha256.Sum256(initial)
	initialDigest := hex.EncodeToString(initialSum[:])

	// Build a refreshed snapshot where f/x is gone and f/z is added under f/.
	refreshedRows := []string{"f/", "f/sub/", "f/sub/y", "f/z"}
	afterDir := write(t, fixture{
		id:   reader.LocalV1,
		rows: gappedTree(refreshedRows),
		ext:  refreshedExt(initial),
	})
	snapManifestBytes, err := os.ReadFile(filepath.Join(afterDir, seekparquet.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	m, err := seekparquet.ParseManifest(snapManifestBytes, seekparquet.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	copied := map[string]string{}
	for i := range m.Parts {
		oldPath := m.Parts[i].File.Path
		newPath, ok := copied[oldPath]
		if !ok {
			newPath = fmt.Sprintf("data/refreshed-%05d.parquet", len(copied))
			b, err := os.ReadFile(filepath.Join(afterDir, filepath.FromSlash(oldPath)))
			if err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(newPath)), b, 0o644); err != nil {
				t.Fatal(err)
			}
			copied[oldPath] = newPath
		}
		m.Parts[i].File.Path = newPath
	}
	snapBytes, err := seekparquet.MarshalManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	snapSum := sha256.Sum256(snapBytes)
	snapDigest := hex.EncodeToString(snapSum[:])
	if err := os.MkdirAll(filepath.Join(dir, "manifests"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "manifests", snapDigest+".json"), snapBytes, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, seekparquet.CurrentName), []byte(snapDigest+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}

	// Issue a page token on "f/" from the initial snapshot before opening via CURRENT.
	origDS, err := reader.OpenDirSnapshot(ctx, dir, initialDigest, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenDirSnapshot initial: %v", err)
	}
	defer origDS.Close()
	origInv, err := Open(origDS)
	if err != nil {
		t.Fatalf("Open initial: %v", err)
	}
	firstPage, err := origInv.Page(ctx, listing.PageRequest{Prefix: []byte("f/"), Limit: 1})
	if err != nil || firstPage.Next == "" || len(firstPage.Entries) != 1 || string(firstPage.Entries[0].Key) != "f/sub/" {
		t.Fatalf("initial Page f/: %+v, %v", firstPage, err)
	}

	// view.OpenDir must follow CURRENT to the refreshed snapshot.
	inv, err := OpenDir(ctx, dir)
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}
	defer inv.Close()

	r, err := inv.Lookup(ctx, []byte("f/z"))
	if err != nil || r.State != listing.LookupPresent {
		t.Fatalf("Lookup f/z: %v, %v; want present", r.State, err)
	}
	proven(t, "Lookup f/z", r.Evidence, "f/z")

	r, err = inv.Lookup(ctx, []byte("f/x"))
	if err != nil || r.State != listing.LookupAbsent {
		t.Fatalf("Lookup f/x: %v, %v; want absent", r.State, err)
	}
	proven(t, "Lookup f/x", r.Evidence, "f/x")

	r, err = inv.Lookup(ctx, []byte("e/missing"))
	if err != nil || r.State != listing.LookupUnknown {
		t.Fatalf("Lookup e/missing: %v, %v; want unknown", r.State, err)
	}
	gapped(t, "Lookup e/missing", r.Evidence)

	var walked []string
	summary, err := inv.Walk(ctx, listing.WalkRequest{Prefix: []byte("f/"), Workers: 1}, func(b listing.WalkBatch) error {
		for _, e := range b.Entries {
			walked = append(walked, string(e.Key))
		}
		return nil
	})
	if err != nil || !summary.Complete || !slices.Equal(walked, refreshedRows) {
		t.Fatalf("Walk f/: complete=%v keys=%v err=%v; want complete %v", summary.Complete, walked, err, refreshedRows)
	}
	proven(t, "Walk f/", summary.Evidence, "f/")

	nextPage, err := inv.Page(ctx, listing.PageRequest{Prefix: []byte("f/"), Limit: 5, Token: firstPage.Next})
	if err != nil || len(nextPage.Entries) != 1 || string(nextPage.Entries[0].Key) != "f/z" {
		t.Fatalf("continued Page f/: %+v, %v; want [f/z]", nextPage, err)
	}
	proven(t, "continued Page f/", nextPage.Evidence, "f/")

	// Malformed CURRENT must be refused by view.OpenDir as ErrInvalidPage.
	if err := os.WriteFile(filepath.Join(dir, seekparquet.CurrentName), []byte("bad\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	badInv, err := OpenDir(ctx, dir)
	if badInv != nil {
		badInv.Close()
	}
	if !errors.Is(err, listing.ErrInvalidPage) {
		t.Errorf("OpenDir with malformed CURRENT: %v, want ErrInvalidPage", err)
	}
}
