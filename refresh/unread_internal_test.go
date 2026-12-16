// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/places"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/localfs"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// unreadListing is a listing of prefix that lists no row, hands on unread
// as places it could not read, and reports unreadable entries.
type unreadListing struct {
	s          *schema.Schema[schema.Ref]
	prefix     string
	unread     []listing.Unread
	unreadable int64
}

func (l unreadListing) Schema() *schema.Schema[schema.Ref] { return l.s }

func (l unreadListing) Run(_ context.Context, _ bind.Env, out bind.Output) (order.Stats, error) {
	for _, u := range l.unread {
		out.Unread(u)
	}
	return order.Stats{}, nil
}

func (l unreadListing) Report() source.Report {
	return source.Report{Coverage: source.Coverage{Prefix: l.prefix, Complete: l.unreadable == 0, StopReason: source.StopEndOfScope, Unreadable: l.unreadable}}
}

func (l unreadListing) Workers() int { return 1 }

// TestProvenWithUnread: with AllowUnread, a read proves the rest of its
// prefix when it located every entry it counts as unreadable, under the
// prefix; it records each place's key and class, in key order, once. A
// directory on another device is recorded as a place of its own
// (other_device), alone too, and stands for no unreadable entry. A place
// outside the prefix, an unreadable entry it did not locate, and, without
// AllowUnread, any place at all refuse the read.
func TestProvenWithUnread(t *testing.T) {
	s, _ := schema.Erased(&localfs.Schema)
	denied := listing.Unread{Key: []byte("d/x/"), Reason: fmt.Errorf("%w: EACCES", listing.ErrAuth)}
	changed := listing.Unread{Key: []byte("d/y"), Reason: fmt.Errorf("%w: changed", listing.ErrUnavailable)}
	mount := listing.Unread{Key: []byte("d/m/"), Reason: fmt.Errorf("%w: mount", listing.ErrOtherDevice)}
	outside := listing.Unread{Key: []byte("e/"), Reason: listing.ErrAuth}
	for _, tc := range []struct {
		name       string
		allow      bool
		unread     []listing.Unread
		unreadable int64
		want       string // the places recorded, or the error
	}{
		{"located", true, []listing.Unread{denied, changed}, 2, "d/x/ permission_denied, d/y io_error"},
		{"located out of order, twice", true, []listing.Unread{changed, denied, changed}, 2, "d/x/ permission_denied, d/y io_error"},
		{"strict", false, []listing.Unread{denied}, 1, "did not read its whole scope"},
		{"other device", true, []listing.Unread{denied, mount}, 1, "d/m/ other_device, d/x/ permission_denied"},
		{"other device alone", true, []listing.Unread{mount}, 0, "d/m/ other_device"},
		{"a mount for an unreadable entry", true, []listing.Unread{mount}, 1, "could not read 1 entries and located 0"},
		{"other device alone, strict", false, []listing.Unread{mount}, 0, "went on past 1 places"},
		{"outside the prefix", true, []listing.Unread{outside}, 1, "outside the prefix"},
		{"a mount above the prefix", true, []listing.Unread{{Key: []byte("d/"), Reason: fmt.Errorf("%w: %w", source.ErrAboveScope, mount.Reason)}}, 0, "outside the prefix"},
		{"unlocated", true, []listing.Unread{denied}, 2, "could not read 2 entries and located 1"},
		{"one place twice for two unreadable", true, []listing.Unread{denied, denied}, 2, "could not read 2 entries and located 1"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := t.TempDir()
			dir, err := dataset.OpenDir(ds)
			if err != nil {
				t.Fatal(err)
			}
			defer dir.Close()
			r := &reading{l: unreadListing{s: s, prefix: "d/", unread: tc.unread, unreadable: tc.unreadable}, rule: objectKeys, prefix: "d/", budget: 1 << 20,
				st: newStaging(dir, ds), allowUnread: tc.allow, emitter: emitter{prefix: "d/", record: tc.allow}}
			defer r.st.remove()

			got, err := r.run(context.Background())
			var places []string
			for _, u := range got.gaps.list {
				places = append(places, string(u.Key)+" "+string(u.Reason))
			}
			switch {
			case err != nil && (!errors.Is(err, ErrIncompleteWalk) || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("%v, want ErrIncompleteWalk: %s", err, tc.want)
			case err == nil && strings.Join(places, ", ") != tc.want:
				t.Fatalf("recorded %q, want %s", places, tc.want)
			case err == nil && (got.summary.Complete || got.summary.Unread != int64(len(tc.unread))):
				t.Fatalf("summary %+v: want the read incomplete, its Unread counted", got.summary)
			}
		})
	}
}

// TestUnreadWithoutEmitKeepsNothing: without Emit, the places a listing
// could not read are counted and recorded as the workers meet them, never
// kept: past the bound nothing of them is held.
func TestUnreadWithoutEmitKeepsNothing(t *testing.T) {
	defer func(n int64) { maxUnreadListed = n }(maxUnreadListed)
	maxUnreadListed = 2
	e := emitter{prefix: "p/", record: true}
	for i := range 100 {
		e.unreadAt(listing.Unread{Key: fmt.Appendf(nil, "p/%03d/", i), Reason: listing.ErrAuth})
	}
	if len(e.pending) != 0 || e.unread != 100 || e.gaps.list != nil || !e.gaps.truncated || e.gaps.count != 100 {
		t.Fatalf("100 places without Emit: %d kept, %d counted, gaps %+v; want none kept, all counted, their count alone", len(e.pending), e.unread, e.gaps)
	}
	if err := e.flush(); err != nil || e.unread != 100 {
		t.Fatalf("flush: %v, %d counted", err, e.unread)
	}
}

// TestGapsBound: past maxUnreadListed places a read records their count
// alone; a place's reason is its class's.
func TestGapsBound(t *testing.T) {
	defer func(n int64) { maxUnreadListed = n }(maxUnreadListed)
	maxUnreadListed = 2
	var g gaps
	for i := range 3 {
		g.add(listing.Unread{Key: fmt.Appendf(nil, "p/%d/", i), Reason: fmt.Errorf("%w: x", listing.ErrUnsupported)}, "p/")
		if i == 1 && (len(g.list) != 2 || g.list[1].Reason != reader.UnreadUnsupported || g.truncated) {
			t.Fatalf("two places: %+v", g)
		}
	}
	if g.list != nil || !g.truncated || g.count != 3 || g.places != 3 {
		t.Fatalf("three places past a bound of two: %+v, want their count alone", g)
	}
	if places.ReasonOf(errors.New("no class")) != reader.UnreadOther || places.ReasonOf(listing.ErrNotDirectory) != reader.UnreadNotDirectory {
		t.Fatal("reasons of a cause of no class, and of ErrNotDirectory")
	}
}

// TestMergeKeepsPlaces: what a refresh leaves of an earlier partial range
// keeps the places that leave out its own keys, each piece its own; a
// range of places counted alone stays so in every piece, its count
// dropped once clipped, and an untouched one keeps its count; the
// directories above the prefix, restated by lookup, prove their own keys,
// and the walked prefix records only the new read's places; and
// past maxUnreadBytes the walked range records its count alone before an
// earlier one does.
func TestMergeKeepsPlaces(t *testing.T) {
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	three := int64(3)
	old := []reader.RefreshedRange{
		{StartKey: []byte("a/"), EndKey: []byte("a0"), ListingStartedAt: at, ListingFinishedAt: at,
			Unread: []reader.Unread{{Key: []byte("a/b/"), Reason: reader.UnreadPermissionDenied}, {Key: []byte("a/c"), Reason: reader.UnreadIOError}}},
		{StartKey: []byte("t/"), EndKey: []byte("t0"), ListingStartedAt: at, ListingFinishedAt: at, UnreadTruncated: true, Unreadable: &three},
		{StartKey: []byte("u/"), EndKey: []byte("u0"), ListingStartedAt: at, ListingFinishedAt: at, UnreadTruncated: true, Unreadable: &three},
	}
	describe := func(out []refreshedRange) []string {
		var s []string
		for _, r := range out {
			d := fmt.Sprintf("%q-%q", r.StartKey, r.EndKey)
			for _, u := range r.Unread {
				d += " " + string(u.Key)
			}
			if r.UnreadTruncated {
				d += " truncated"
				if r.Unreadable != nil {
					d += fmt.Sprint(*r.Unreadable)
				}
			}
			s = append(s, d)
		}
		return s
	}
	dated := func(prefix string, g gaps) []reader.RefreshedRange {
		var out []reader.RefreshedRange
		ranges := entryKeys.replaced(prefix)
		for i, kr := range ranges {
			d := datedRange{keyRange: kr, window: window{at.Add(time.Hour), at.Add(time.Hour)}}
			if i == len(ranges)-1 {
				d.gaps = g
			}
			out = append(out, d.recorded())
		}
		return out
	}

	got := describe(mergeRefreshed(old, dated("a/b/d/", gaps{list: []reader.Unread{{Key: []byte("a/b/d/q/"), Reason: reader.UnreadIOError}}, count: 1}), true, maxUnreadBytes))
	want := []string{
		`"a"-"a\x00"`, `"a/"-"a/\x00"`, // restated by lookup: their own keys
		`"a/\x00"-"a/b"`, // no key at or under "a/b/" or "a/c"
		`"a/b"-"a/b\x00"`, `"a/b\x00"-"a/b/"`, `"a/b/"-"a/b/\x00"`,
		`"a/b/\x00"-"a/b/d" a/b/`, // "a/b/" still leaves out "a/b/c"
		`"a/b/d"-"a/b/d\x00"`,
		`"a/b/d\x00"-"a/b/d/" a/b/`,
		`"a/b/d/"-"a/b/d0" a/b/d/q/`, // walked: the new read's place alone
		`"a/b/d0"-"a0" a/b/ a/c`,
		`"t/"-"t0" truncated3`, `"u/"-"u0" truncated3`,
	}
	if !slices.Equal(got, want) {
		t.Fatalf("merged\n%q\nwant\n%q", got, want)
	}

	got = describe(mergeRefreshed(old, dated("t/x/", gaps{}), true, maxUnreadBytes))
	if want := []string{`"t"-"t\x00"`, `"t/"-"t/\x00"`, `"t/\x00"-"t/x" truncated`, `"t/x"-"t/x\x00"`, `"t/x\x00"-"t/x/" truncated`, `"t/x/"-"t/x0"`,
		`"t/x0"-"t0" truncated`, `"u/"-"u0" truncated3`}; !slices.Equal(got[len(got)-8:], want) {
		t.Fatalf("a range of places counted alone, clipped: %q, want it to end %q", got, want)
	}

	defer func(n int) { maxUnreadBytes = n }(maxUnreadBytes)
	maxUnreadBytes = 300 // the earlier places, not the new one's beside them
	got = describe(mergeRefreshed(old, dated("p/", gaps{list: []reader.Unread{{Key: []byte("p/q/"), Reason: reader.UnreadIOError}}, count: 1}), true, maxUnreadBytes))
	if !slices.Contains(got, `"a/"-"a0" a/b/ a/c`) || !slices.Contains(got, `"p/"-"p0" truncated1`) {
		t.Fatalf("past the budget: %q, want the walked range's places counted alone and the earlier ones kept", got)
	}
	maxUnreadBytes = 10
	got = describe(mergeRefreshed(old, dated("p/", gaps{}), true, maxUnreadBytes))
	if !slices.Contains(got, `"a/"-"a0" truncated2`) {
		t.Fatalf("still past the budget: %q, want every range's places counted alone", got)
	}
}

// TestOtherDevicePlaceKept: a directory on another device a read did not
// enter is a place like an unread one: a later refresh beside it under the
// same parent keeps it, so the manifest stays of version 2, and only a
// read that walks it again supersedes it; it is never counted as
// unreadable, past the bound either.
func TestOtherDevicePlaceKept(t *testing.T) {
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	initial := strings.Repeat("ab", 32)
	old := []reader.RefreshedRange{{StartKey: []byte("a/"), EndKey: []byte("a0"), ListingStartedAt: at, ListingFinishedAt: at,
		Unread: []reader.Unread{{Key: []byte("a/m/"), Reason: reader.UnreadOtherDevice}}}}
	dated := func(prefix string, g gaps) []reader.RefreshedRange {
		var out []reader.RefreshedRange
		ranges := entryKeys.replaced(prefix)
		for i, kr := range ranges {
			d := datedRange{keyRange: kr, window: window{at.Add(time.Hour), at.Add(time.Hour)}}
			if i == len(ranges)-1 {
				d.gaps = g
			}
			out = append(out, d.recorded())
		}
		return out
	}
	version := func(merged []refreshedRange) int {
		ext, err := refreshedExtensions(reader.Metadata{InitialManifestSHA256: &initial}, []byte(`{"swath":{"version":1}}`), merged, at)
		if err != nil {
			t.Fatal(err)
		}
		var v struct {
			Swath struct {
				Version int `json:"version"`
			} `json:"swath"`
		}
		if err := json.Unmarshal(ext, &v); err != nil {
			t.Fatal(err)
		}
		return v.Swath.Version
	}
	places := func(merged []refreshedRange) []string {
		var out []string
		for _, r := range merged {
			for _, u := range r.Unread {
				out = append(out, fmt.Sprintf("%q: %s %s", r.StartKey, u.Key, u.Reason))
			}
		}
		return out
	}

	beside := mergeRefreshed(old, dated("a/x/", gaps{}), true, maxUnreadBytes)
	if got := places(beside); !slices.Equal(got, []string{`"a/\x00": a/m/ other_device`}) || slices.ContainsFunc(got, func(s string) bool { return strings.HasPrefix(s, `"a/x/"`) }) {
		t.Fatalf("a complete refresh of a/x/ beside the mount: %q, want the mount kept where a/m/ lies", got)
	}
	if v := version(beside); v != reader.PartialMetadataVersion {
		t.Fatalf("version %d with the mount's place kept, want 2", v)
	}
	again := mergeRefreshed(old, dated("a/", gaps{}), true, maxUnreadBytes)
	if got := places(again); got != nil {
		t.Fatalf("a complete refresh of a/, which walked a/m/ again: %q", got)
	}
	if v := version(again); v != reader.MetadataVersion {
		t.Fatalf("version %d with no place left, want 1", v)
	}

	defer func(n int64) { maxUnreadListed = n }(maxUnreadListed)
	maxUnreadListed = 2
	var g gaps
	for _, u := range []listing.Unread{
		{Key: []byte("p/m1/"), Reason: fmt.Errorf("%w: mount", listing.ErrOtherDevice)},
		{Key: []byte("p/m2/"), Reason: fmt.Errorf("%w: mount", listing.ErrOtherDevice)},
		{Key: []byte("p/x/"), Reason: listing.ErrAuth},
	} {
		g.add(u, "p/")
	}
	if !g.truncated || g.count != 1 || g.otherDevice != 2 {
		t.Fatalf("two mounts and one unreadable past a bound of two: %+v, want the count of one unreadable", g)
	}
}

// floodListing is a listing of p/ that lists no row and hands on n places
// it could not read from workers goroutines at once, until ctx ends; after
// each it calls check. It reports what it handed on as unreadable. A
// worker that panics stops, and the run returns the panic as its error,
// as the order stage's workers do.
type floodListing struct {
	s       *schema.Schema[schema.Ref]
	n       int
	workers int
	check   func()
	met     *atomic.Int64
}

func (l floodListing) Schema() *schema.Schema[schema.Ref] { return l.s }

func (l floodListing) Run(ctx context.Context, _ bind.Env, out bind.Output) (order.Stats, error) {
	var wg sync.WaitGroup
	var mu sync.Mutex
	var panicked error
	for w := range l.workers {
		wg.Go(func() {
			defer func() {
				if v := recover(); v != nil {
					mu.Lock()
					panicked = fmt.Errorf("a worker panicked: %v", v)
					mu.Unlock()
				}
			}()
			for i := w; i < l.n && ctx.Err() == nil; i += l.workers {
				out.Unread(listing.Unread{Key: fmt.Appendf(nil, "p/%06d/", i), Reason: listing.ErrAuth})
				l.met.Add(1)
				l.check()
			}
		})
	}
	wg.Wait()
	if panicked != nil {
		return order.Stats{}, panicked
	}
	return order.Stats{}, ctx.Err()
}

func (l floodListing) Report() source.Report {
	return source.Report{Coverage: source.Coverage{Prefix: "p/", StopReason: source.StopEndOfScope, Unreadable: l.met.Load()}}
}

func (l floodListing) Workers() int { return l.workers }

// TestEmitUnreadBounded: with Emit, a listing that meets a great many
// places it could not read and lists no row keeps no more than a bound of
// them: the worker that fills the bound hands them on, never while Emit is
// in another call. Every place reaches Emit once; an error Emit returns
// from a worker's call ends the listing, and is the preparation's.
func TestEmitUnreadBounded(t *testing.T) {
	defer func(n int) { maxPendingUnread = n }(maxPendingUnread)
	maxPendingUnread = 8
	s, _ := schema.Erased(&localfs.Schema)
	const n = 2000

	for _, fail := range []bool{false, true} {
		t.Run(fmt.Sprintf("Emit fails %v", fail), func(t *testing.T) {
			ds := t.TempDir()
			dir, err := dataset.OpenDir(ds)
			if err != nil {
				t.Fatal(err)
			}
			defer dir.Close()

			var inCall, calls atomic.Int64
			stop := errors.New("stop")
			r := &reading{rule: objectKeys, prefix: "p/", budget: 1 << 20, st: newStaging(dir, ds), allowUnread: true}
			r.emitter = emitter{prefix: "p/", record: true, emit: func(b listing.WalkBatch) error {
				if inCall.Add(1) != 1 {
					t.Error("Emit called while in another call")
				}
				defer inCall.Add(-1)
				if calls.Add(1) == 3 && fail {
					return stop
				}
				return nil
			}}
			var kept atomic.Int64
			r.l = floodListing{s: s, n: n, workers: 4, met: new(atomic.Int64), check: func() {
				r.emitter.mu.Lock()
				if k := int64(len(r.emitter.pending)); k > kept.Load() {
					kept.Store(k)
				}
				r.emitter.mu.Unlock()
			}}
			defer r.st.remove()

			got, err := r.run(context.Background())
			if k := kept.Load(); k > int64(maxPendingUnread) {
				t.Fatalf("%d places kept at once, want at most %d", k, maxPendingUnread)
			}
			met := r.l.(floodListing).met.Load()
			switch {
			case fail && (!errors.Is(err, stop) || met == n):
				t.Fatalf("Emit failed: %v after %d of %d places, want its error and the listing ended", err, met, n)
			case !fail && (err != nil || calls.Load() != n || got.summary.Unread != n || got.gaps.count != n):
				t.Fatalf("%v: %d calls, summary %+v, %d recorded; want %d of each", err, calls.Load(), got.summary, got.gaps.count, n)
			}
		})
	}
}

// TestTruncatedCountIsTheListings: past the bound a read records the
// count of entries its listing could not read, not of the places it
// handed on, of which one may come twice.
func TestTruncatedCountIsTheListings(t *testing.T) {
	defer func(n int64) { maxUnreadListed = n }(maxUnreadListed)
	maxUnreadListed = 2
	s, _ := schema.Erased(&localfs.Schema)
	ds := t.TempDir()
	dir, err := dataset.OpenDir(ds)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	denied := listing.Unread{Key: []byte("d/x/"), Reason: listing.ErrAuth}
	mount := func(k string) listing.Unread {
		return listing.Unread{Key: []byte(k), Reason: fmt.Errorf("%w: mount", listing.ErrOtherDevice)}
	}
	r := &reading{l: unreadListing{s: s, prefix: "d/", unread: []listing.Unread{mount("d/m1/"), mount("d/m2/"), denied, denied}, unreadable: 1},
		rule: objectKeys, prefix: "d/", budget: 1 << 20, st: newStaging(dir, ds), allowUnread: true, emitter: emitter{prefix: "d/", record: true}}
	defer r.st.remove()

	got, err := r.run(context.Background())
	if err != nil || !got.gaps.truncated || got.gaps.count != 1 {
		t.Fatalf("%v, gaps %+v; want truncated with the listing's count of 1", err, got.gaps)
	}
}

// TestClippedTruncatedCount: a later refresh that clips a range recorded
// past the bound leaves each piece its count only when that count is 0
// (every place a mount), which holds for any part of the range; another
// count it cannot share out, and drops.
func TestClippedTruncatedCount(t *testing.T) {
	at := time.Date(2026, 12, 1, 0, 0, 0, 0, time.UTC)
	for _, n := range []int64{0, 3} {
		old := []reader.RefreshedRange{{StartKey: []byte("a/"), EndKey: []byte("a0"), ListingStartedAt: at, ListingFinishedAt: at,
			UnreadTruncated: true, Unreadable: new(n)}}
		var ranges []reader.RefreshedRange
		for _, kr := range entryKeys.replaced("a/x/") {
			ranges = append(ranges, datedRange{keyRange: kr, window: window{at.Add(time.Hour), at.Add(time.Hour)}}.recorded())
		}
		var got []string
		for _, r := range mergeRefreshed(old, ranges, true, maxUnreadBytes) {
			if r.added {
				continue
			}
			c := "unknown"
			if r.Unreadable != nil {
				c = fmt.Sprint(*r.Unreadable)
			}
			got = append(got, fmt.Sprintf("truncated %v count %s", r.UnreadTruncated, c))
		}
		want := "truncated true count " + map[int64]string{0: "0", 3: "unknown"}[n]
		if len(got) < 2 || slices.ContainsFunc(got, func(s string) bool { return s != want }) {
			t.Errorf("a range of count %d clipped by a/x/: pieces %q, want each %s", n, got, want)
		}
	}
}

// TestAllowOtherDevice: with AllowOtherDevice and without AllowUnread, a
// read whose only places are directories on another device under the
// prefix records them (other_device), past the bound by a count of 0
// entries it could not read; one place it could not read, or one outside
// the prefix, refuses it.
func TestAllowOtherDevice(t *testing.T) {
	defer func(n int64) { maxUnreadListed = n }(maxUnreadListed)
	maxUnreadListed = 2
	s, _ := schema.Erased(&localfs.Schema)
	denied := listing.Unread{Key: []byte("d/x/"), Reason: fmt.Errorf("%w: EACCES", listing.ErrAuth)}
	mount := func(k string) listing.Unread {
		return listing.Unread{Key: []byte(k), Reason: fmt.Errorf("%w: mount", listing.ErrOtherDevice)}
	}
	for _, tc := range []struct {
		name       string
		unread     []listing.Unread
		unreadable int64
		want       string // the places recorded, or the error
	}{
		{"mounts", []listing.Unread{mount("d/n/"), mount("d/m/")}, 0, "d/m/ other_device, d/n/ other_device"},
		{"mounts past the bound", []listing.Unread{mount("d/n/"), mount("d/m/"), mount("d/o/")}, 0, "truncated 0"},
		{"a mount and a place not read", []listing.Unread{mount("d/m/"), denied}, 1, "did not read its whole scope"},
		{"a place not read the listing did not count", []listing.Unread{mount("d/m/"), denied}, 0, "went on past 1 places"},
		{"a mount outside the prefix", []listing.Unread{mount("e/m/")}, 0, "outside the prefix"},
		{"a mount above the prefix", []listing.Unread{{Key: []byte("d/"), Reason: fmt.Errorf("%w: %w", source.ErrAboveScope, mount("d/").Reason)}}, 0, "outside the prefix"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ds := t.TempDir()
			dir, err := dataset.OpenDir(ds)
			if err != nil {
				t.Fatal(err)
			}
			defer dir.Close()
			r := &reading{l: unreadListing{s: s, prefix: "d/", unread: tc.unread, unreadable: tc.unreadable}, rule: objectKeys, prefix: "d/", budget: 1 << 20,
				st: newStaging(dir, ds), allowOtherDevice: true, emitter: emitter{prefix: "d/", record: true}}
			defer r.st.remove()

			got, err := r.run(context.Background())
			var places []string
			for _, u := range got.gaps.list {
				places = append(places, string(u.Key)+" "+string(u.Reason))
			}
			if got.gaps.truncated {
				places = []string{fmt.Sprintf("truncated %d", got.gaps.count)}
			}
			switch {
			case err != nil && (!errors.Is(err, ErrIncompleteWalk) || !strings.Contains(err.Error(), tc.want)):
				t.Fatalf("%v, want ErrIncompleteWalk: %s", err, tc.want)
			case err == nil && strings.Join(places, ", ") != tc.want:
				t.Fatalf("recorded %q, want %s", places, tc.want)
			}
		})
	}
}

// TestEmitPanicOnWorker: an Emit that panics when a worker hands it the
// places that fill the bound leaves the emitter usable: the listing's
// recovered panic is the preparation's error, it returns, and Emit is not
// called again.
func TestEmitPanicOnWorker(t *testing.T) {
	defer func(n int) { maxPendingUnread = n }(maxPendingUnread)
	maxPendingUnread = 8
	s, _ := schema.Erased(&localfs.Schema)
	ds := t.TempDir()
	dir, err := dataset.OpenDir(ds)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()

	var calls atomic.Int64
	r := &reading{rule: objectKeys, prefix: "p/", budget: 1 << 20, st: newStaging(dir, ds), allowUnread: true}
	r.emitter = emitter{prefix: "p/", record: true, emit: func(listing.WalkBatch) error {
		calls.Add(1)
		panic("Emit")
	}}
	r.l = floodListing{s: s, n: 100, workers: 4, met: new(atomic.Int64), check: func() {}}
	defer r.st.remove()

	done := make(chan error, 1)
	go func() {
		_, err := r.run(context.Background())
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "Emit panicked: Emit") || calls.Load() != 1 {
			t.Fatalf("%v after %d calls of Emit; want its panic, after one", err, calls.Load())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("the preparation did not return after Emit panicked on a worker")
	}
}

// TestEmitUnreadHeldBound: while Emit is in a call with the places a
// worker filled the bound with, no other place is taken: a worker that
// meets one waits, so no more than the bound are held, and none can be
// handed on after a batch of entries that came after it.
func TestEmitUnreadHeldBound(t *testing.T) {
	defer func(n int) { maxPendingUnread = n }(maxPendingUnread)
	maxPendingUnread = 4
	const n = 4
	in, release := make(chan struct{}), make(chan struct{})
	var once sync.Once
	e := &emitter{prefix: "p/", emit: func(b listing.WalkBatch) error {
		if len(b.Unread) > 0 {
			once.Do(func() { close(in); <-release })
		}
		return nil
	}}
	place := func(i int) listing.Unread {
		return listing.Unread{Key: fmt.Appendf(nil, "p/%d/", i), Reason: listing.ErrAuth}
	}

	var wg sync.WaitGroup
	defer wg.Wait()
	wg.Go(func() {
		for i := range n {
			e.unreadAt(place(i)) // the last fills the bound: Emit waits
		}
	})
	<-in // Emit holds the first batch
	var taken atomic.Int64
	wg.Go(func() {
		for i := range n {
			e.unreadAt(place(n + i))
			taken.Add(1)
		}
	})
	time.Sleep(100 * time.Millisecond)
	got := taken.Load()
	close(release)
	if got != 0 {
		t.Fatalf("%d more places taken while Emit held a full batch, want none", got)
	}
}

// TestLeaveOutOwnOutput: the walked range less the listing's own output,
// its name with and without the "/" and every key under it, is recorded as
// the pieces around it, each with the places that leave out a key of it;
// a place that leaves out a key of none, or a count alone, makes every
// piece record its places by a count alone, of 0 if the read's is, else
// of no number: no piece claims the whole read's count.
func TestLeaveOutOwnOutput(t *testing.T) {
	at := time.Now()
	walked := func(g gaps) datedRange {
		return datedRange{keyRange: prefixRange("out/"), window: window{at, at}, gaps: g}
	}
	place := func(k string) reader.Unread {
		return reader.Unread{Key: []byte(k), Reason: reader.UnreadPermissionDenied}
	}
	describe := func(ds []datedRange) []string {
		var s []string
		for _, d := range ds {
			x := fmt.Sprintf("%q-%q", d.Start, d.End)
			for _, u := range d.gaps.list {
				x += " " + string(u.Key)
			}
			switch {
			case d.gaps.truncated && d.gaps.countUnknown:
				x += " truncated?"
			case d.gaps.truncated:
				x += fmt.Sprintf(" truncated%d", d.gaps.count)
			}
			s = append(s, x)
		}
		return s
	}

	if got := describe(leaveOut(walked(gaps{}), nil, true)); !slices.Equal(got, []string{`"out/"-"out0"`}) {
		t.Fatalf("no own output: %q", got)
	}
	got := describe(leaveOut(walked(gaps{list: []reader.Unread{place("out/a/"), place("out/z/")}, count: 2}), []string{"out/ds/"}, true))
	if want := []string{`"out/"-"out/ds" out/a/`, `"out/ds\x00"-"out/ds/"`, `"out/ds0"-"out0" out/z/`}; !slices.Equal(got, want) {
		t.Fatalf("pieces %q, want %q", got, want)
	}
	got = describe(leaveOut(walked(gaps{truncated: true, count: 5}), []string{"out/ds/"}, true))
	if want := []string{`"out/"-"out/ds" truncated?`, `"out/ds\x00"-"out/ds/" truncated?`, `"out/ds0"-"out0" truncated?`}; !slices.Equal(got, want) {
		t.Fatalf("a count alone: %q, want no count on any piece", got)
	}
	got = describe(leaveOut(walked(gaps{truncated: true}), []string{"out/ds/"}, true))
	if want := []string{`"out/"-"out/ds" truncated0`, `"out/ds\x00"-"out/ds/" truncated0`, `"out/ds0"-"out0" truncated0`}; !slices.Equal(got, want) {
		t.Fatalf("a count of 0 alone: %q, want it on every piece", got)
	}
	got = describe(leaveOut(walked(gaps{list: []reader.Unread{place("out/ds/x/")}, count: 1}), []string{"out/ds/"}, true))
	if want := []string{`"out/"-"out/ds" truncated?`, `"out/ds\x00"-"out/ds/" truncated?`, `"out/ds0"-"out0" truncated?`}; !slices.Equal(got, want) {
		t.Fatalf("a place in the own output: %q, want %q", got, want)
	}
}

// TestCheckedRefusesOwnOutput: a row the read hands on at the listing's own
// output, at its name with or without the "/" or under it, is refused;
// one beside it is written.
func TestCheckedRefusesOwnOutput(t *testing.T) {
	for key, refused := range map[string]bool{"out/ds": true, "out/ds/": true, "out/ds/x": true, "out/ds.txt": false, "out/ds0": false, "out/d": false} {
		c := &checked{next: discard{}, prefix: "out/", own: []string{"out/ds/"}}
		err := c.Write(context.Background(), [][]schema.Row[schema.Ref]{{{Key: key}}})
		if errors.Is(err, ErrIncompleteWalk) != refused {
			t.Errorf("%s: %v, refused want %v", key, err, refused)
		}
	}
}

type discard struct{}

func (discard) Write(context.Context, [][]schema.Row[schema.Ref]) error { return nil }
