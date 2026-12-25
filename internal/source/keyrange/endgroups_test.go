// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package keyrange

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange/keyrangetest"
)

// lying answers through v, except the first request lie matches (every
// one, always), which gets lie's page instead: a service that ends a
// listing early once (or every time it is asked that way).
type lying struct {
	*versioned
	match  func(q *Query) bool
	page   func(v *versioned) *Page[Object]
	always bool
	mu     sync.Mutex
	done   bool
}

// told: the lie was told.
func (f *lying) told() bool {
	f.mu.Lock()
	defer f.mu.Unlock()
	return f.done
}

func (f *lying) fetch(ctx context.Context, q *Query) (*Page[Object], error) {
	f.mu.Lock()
	hit := (!f.done || f.always) && f.match != nil && f.match(q)
	f.done = f.done || hit
	f.mu.Unlock()
	if hit {
		return f.page(f.versioned), nil
	}
	return f.versioned.fetch(ctx, q)
}

// endGroupEngine is a versions engine with the end check, whose bounds
// refuse control characters, as S3's do.
func endGroupEngine(t *testing.T, f Fetch[Object], opt Options) *Engine[Object] {
	t.Helper()
	p, err := New(opt, Description[Object]{Target: "test", Listing: Listing, Groups: true, Unbounded: true, GroupID: sizeID, Detach: groupSchema.Detach,
		AcceptBound: func(s string) bool {
			return SafeKey(s) && !strings.ContainsFunc(s, func(r rune) bool { return r < 0x20 })
		},
		Size: func(o *Object) int64 { return o.Size }}, f)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

// sizeID is a row's identity within its key for the versioned fakes: its
// Size, its index in the fake's rows.
func sizeID(o *Object) string { return strconv.FormatInt(o.Size, 10) }

// sizes are rows' Size, their index in the fake's rows.
func sizes(rows []Row) []int64 {
	out := make([]int64, len(rows))
	for i, r := range rows {
		out[i] = r.Data.Size
	}
	return out
}

// TestEndCheckUnsafeTerminalVersions: on a correct versions listing whose
// last key holds a control character and has versions across pages, the
// ladder lists from the key's accepted prefix and drops its versions,
// equal keys, as the store lists them: the listing is exact, not refused.
func TestEndCheckUnsafeTerminalVersions(t *testing.T) {
	keys := []string{"a/1", "a/2", "a/3", "a/x\x01"}
	v := newVersioned(keys, func(i int) int { return 1 + 3*(i/3) }, 1) // a/x\x01 has four versions
	for _, page := range []int{1, 2, 1000} {
		p := endGroupEngine(t, v.fetch, Options{Workers: 1, PageSize: page, SplitCoin: func() bool { return false }})
		b := &batches{}
		if err := p.expandRange(t.Context(), Range{lo: "a/1", open: true, id: 1, born: fromSeed}, b); err != nil {
			t.Fatalf("page %d: %v", page, err)
		}
		if want := v.want("", "a/1"); !slices.Equal(b.keys, keysOf(want)) {
			t.Fatalf("page %d: listed %q, want %q", page, b.keys, keysOf(want))
		}
		if st := p.Stats(); st.Get(cEndLadders) == 0 {
			t.Fatalf("page %d: no ladder: the unsafe key's claim was not checked", page)
		}
	}
}

// TestEndCheckGroupCutAtBound: a page the service calls final that ends
// inside the versions of the range's upper bound does not complete it:
// only a key past hi does. The bound's versions are listed whole.
func TestEndCheckGroupCutAtBound(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	v := newVersioned([]string{"a/1", "b", "c"}, func(i int) int { return []int{1, 3, 1}[i] }, 1)
	f := &lying{versioned: v, match: func(q *Query) bool { return q.After == "a/1" && q.Token == "" },
		page: func(v *versioned) *Page[Object] { return &Page[Object]{Rows: []Row{v.rows[1]}} }} // b's first version, final
	p := endGroupEngine(t, f.fetch, Options{Workers: 1, PageSize: 10})
	p.witness(0, &Page[Object]{Rows: []Row{v.rows[4]}}) // c, listed by the range above
	b := &batches{}
	if err := p.expandRange(t.Context(), Range{lo: "a/1", hi: "b", id: 1, born: fromSeed}, b); err != nil {
		t.Fatal(err)
	}
	var got []int64
	for _, r := range b.rowsOf() {
		got = append(got, r.Data.Size)
	}
	if want := []int64{1, 2, 3}; !slices.Equal(got, want) || !f.done {
		t.Fatalf("emitted rows %v, want b's three versions %v (lie told %v)", got, want, f.done)
	}
}

// lastKeyChains are the chains whose final page the end check confirms in
// group mode: a range from after a/1, open or bounded at hi b, the seed's
// first page and the sequential chain, both resumed after a/1.
var lastKeyChains = []string{"open", "bounded", "seed", "sequential"}

// listLastKey lists, over chain (lastKeyChains), the keys after a/1 a
// store fetch answers, at page size page.
func listLastKey(t *testing.T, chain string, fetch Fetch[Object], modified func(*Object) int64, page int) ([]Row, Stats, error) {
	t.Helper()
	opt := Options{Workers: 1, PageSize: page, SplitCoin: func() bool { return false }}
	switch chain {
	case "seed":
		opt.Seed, opt.SeedFirstPage, opt.Resume, opt.SplitCoin = true, true, &Resume{After: "a/1"}, nil
	case "sequential":
		opt.Sequential, opt.Resume = true, &Resume{After: "a/1"}
	}
	p, err := New(opt, Description[Object]{Target: "test", Listing: Listing, Groups: true, Unbounded: true, GroupID: sizeID, Detach: groupSchema.Detach,
		Modified: modified, Size: func(o *Object) int64 { return o.Size }}, fetch)
	if err != nil {
		t.Fatal(err)
	}
	b := &batches{}
	switch chain {
	case "open":
		err = p.expandRange(t.Context(), Range{lo: "a/1", open: true, id: 1, born: fromSeed}, b)
	case "bounded":
		err = p.expandRange(t.Context(), Range{lo: "a/1", hi: "b", id: 1, born: fromSeed}, b)
	case "sequential":
		err = p.expandSequential(t.Context(), b)
	case "seed":
		after := "a/1"
		c := &collect{}
		_, err = order.Run[Range, Object](t.Context(), p, c, &groupSchema, order.Options{Workers: 1, Budget: 1 << 22, Groups: true, After: &after})
		b.rows = c.rows
	}
	return b.rowsOf(), p.Stats(), err
}

// TestEndCheckLastKeyVersionsCut: a page the service calls final after a/1
// ends inside the versions of b, the scope's last key: two of three on the
// chain's first page, or, at page size 2, the third of four on the page
// after b's first two (held, or emitted by the sequential chain). Or the
// final page is empty and holds none of b's rows: after b's first two,
// held (page size 2), or after its first three, emitted in an open group
// (page size 1). No key follows b, so nothing contradicts the claim, and
// before the check b's other versions were lost with exit 0. Now b's
// versions are confirmed by b's own prefix: a range lists b again whole,
// the seed tiles again, and a resumed sequential chain, which emits its
// pages whole, stops (end_check.cut_emitted), as a range does whose group
// of b is emitted in part. A store that answers so every time stops every
// chain with omitted_keys, in a bounded number of requests: a range that
// lists b again each time stops naming b (end_check.cut_again). Never exit
// 0 short.
func TestEndCheckLastKeyVersionsCut(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	chain := func(q *Query) bool { return q.Prefix == "" && q.Delimiter == "" }
	for _, tc := range []struct {
		page, versions int
		match          func(q *Query) bool
		cut            func(rows []Row) []Row // the final page's rows
		emitted        bool                   // b's group is emitted in part: every chain stops
	}{
		{10, 3, func(q *Query) bool { return chain(q) && q.After == "a/1" && q.Token == "" }, func(rows []Row) []Row { return rows[1:3] }, false},
		{2, 4, func(q *Query) bool { return chain(q) && q.Token != "" }, func(rows []Row) []Row { return rows[3:4] }, false},
		{2, 4, func(q *Query) bool { return chain(q) && q.Token == "3" }, func([]Row) []Row { return nil }, false},
		{1, 4, func(q *Query) bool { return chain(q) && q.Token == "4" }, func([]Row) []Row { return nil }, true},
	} {
		for _, always := range []bool{false, true} {
			for _, name := range lastKeyChains {
				v := newVersioned([]string{"a/1", "b"}, func(i int) int { return 1 + (tc.versions-1)*i }, 1) // b: rows 1..versions
				f := &lying{versioned: v, always: always, match: tc.match,
					page: func(v *versioned) *Page[Object] { return &Page[Object]{Rows: slices.Clone(tc.cut(v.rows))} }}
				fetch, calls := lieAt(f.fetch, 200)
				rows, st, err := listLastKey(t, name, fetch, nil, tc.page)
				want := sizes(v.rows[1:])
				exact := err == nil && slices.Equal(sizes(rows), want)
				stopped := errors.Is(err, source.ErrOmitted)
				emitted := name == "sequential" || tc.emitted
				again := always && !emitted
				if !f.told() || !exact && !stopped || st.Get(cEndGroupsCut) == 0 || always && !stopped ||
					emitted && (!stopped || st.Get(cEndCutEmitted) != 1) || !always && !emitted && !exact ||
					again && (st.Get(cEndCutAgain) != 1 || st.Get(cEndOmitted) != 0 || !strings.Contains(err.Error(), `inside the entries of "b"`)) {
					t.Errorf("page %d, cut %v, %s, every time %v: err %v, rows %v, %d requests, cut %d, cut emitted %d, cut again %d, omitted %d: "+
						"want b's versions %v, or omitted_keys where the store keeps cutting them or the chain emitted them", tc.page,
						sizes(tc.cut(v.rows)), name, always, err, sizes(rows), calls.Load(), st.Get(cEndGroupsCut), st.Get(cEndCutEmitted),
						st.Get(cEndCutAgain), st.Get(cEndOmitted), want)
				}
			}
		}
	}
}

// TestEndCheckLastKeyVersionsWhole: on a correct store the scope's last
// key b has four versions, on one page or across pages (at page size 1 a
// range's group is open over three), and the confirmation of its versions
// finds the chain's last one with nothing after it: every chain lists
// exactly, at one request a claim where they fit a page. Changes during
// the run, seen by the confirmation and not by the chain, are no cut: a
// newer version of b and a key ba with versions of its own written after
// the chain listed b, whether they carry the run's time or an earlier one
// (a multipart upload begun before the run); a middle version of b
// deleted. A chain whose page that holds b's last version is truncated,
// and whose next page is empty and final, confirms b by the last version
// it holds: held (a range's whole group on one page), or the last of the
// sequential chain's pages.
func TestEndCheckLastKeyVersionsWhole(t *testing.T) {
	v := newVersioned([]string{"a/1", "b"}, func(i int) int { return 1 + 3*i }, 1) // b: rows 1-4
	// during is the Size of a row written during the run.
	const during = 99
	written := append([]Row{{Key: "b", Data: Object{Size: during}}}, v.rows[1:]...)
	for range 3 {
		written = append(written, Row{Key: "ba", Data: Object{Size: during}})
	}
	for _, tc := range []struct {
		change    string
		later     []Row // the store the confirmation lists (nil: unchanged)
		stamp     int64 // the time of the rows written during the run (0: now)
		emptyTail bool  // the page with b's last version is truncated, the next empty and final
	}{
		{"none", nil, 0, false},
		{"written", written, 0, false},
		{"written, an earlier time", written, 1, false},
		{"middle version deleted", []Row{v.rows[0], v.rows[1], v.rows[3], v.rows[4]}, 0, false},
		{"an empty final page after b's last version", nil, 0, true},
	} {
		modified := func(o *Object) int64 {
			if o.Size == during && tc.stamp == 0 {
				return time.Now().UnixMicro()
			}
			return 1
		}
		fetch := v.fetch
		if tc.later != nil {
			later := &versioned{rows: tc.later}
			fetch = func(ctx context.Context, q *Query) (*Page[Object], error) {
				if q.Prefix == "b" {
					return later.fetch(ctx, q)
				}
				return v.fetch(ctx, q)
			}
		}
		if tc.emptyTail {
			fetch = func(ctx context.Context, q *Query) (*Page[Object], error) {
				if q.Token == "end" {
					return &Page[Object]{}, nil
				}
				pg, err := v.fetch(ctx, q)
				if n := len(pg.Rows); err == nil && q.Prefix == "" && n > 0 && pg.Rows[n-1].Data.Size == 4 && !pg.Truncated {
					pg.Truncated, pg.Token = true, "end"
				}
				return pg, err
			}
		}
		// The pages of b's versions the confirmation lists, and at most one
		// past them, to ba or the end: one request where they fit a page.
		n := 4
		if tc.later != nil {
			n = len(slices.DeleteFunc(slices.Clone(tc.later), func(r Row) bool { return r.Key != "b" }))
		}
		for _, page := range []int{1, 2, 10} {
			for _, chain := range lastKeyChains {
				rows, st, err := listLastKey(t, chain, fetch, modified, page)
				checks, requests := st.Get(cEndGroupChecks), st.Get(cEndGroupRequests)
				want := checks * int64(n/page+1)
				if err != nil || !slices.Equal(sizes(rows), []int64{1, 2, 3, 4}) || checks == 0 || requests > want ||
					st.Get(cEndGroupsCut)+st.Get(cEndGroupAnchorGone) != 0 {
					t.Errorf("%s, page %d, %s: err %v, rows %v, checks %d, requests %d (want at most %d), cut %d, anchor gone %d: want b's "+
						"four versions, no cut", chain, page, tc.change, err, sizes(rows), checks, requests, want, st.Get(cEndGroupsCut),
						st.Get(cEndGroupAnchorGone))
				}
			}
		}
	}
}

// TestEndCheckLastKeyPublished: a run resumed after a/x\x01, the scope's
// last key, which an earlier run published and the provider refuses as a
// bound: the chain starts after a/x and the service answers it with a
// final page that holds only a/x\x01's first version. Those rows are the
// earlier run's and the chain drops them, so their versions are not
// confirmed: the run ends exactly, nothing emitted, not stopped as a cut
// (a range and the sequential chain).
func TestEndCheckLastKeyPublished(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	for _, sequential := range []bool{false, true} {
		v := newVersioned([]string{"a/1", "a/x\x01"}, func(i int) int { return 1 + 2*i }, 1) // a/x\x01: rows 1-3
		f := &lying{versioned: v, always: true, match: func(q *Query) bool { return q.Prefix == "" && q.After == "a/x" && q.Token == "" },
			page: func(v *versioned) *Page[Object] { return &Page[Object]{Rows: slices.Clone(v.rows[1:2])} }}
		p := endGroupEngine(t, f.fetch, Options{Workers: 1, PageSize: 10, Resume: &Resume{After: "a/x\x01"}, Sequential: sequential,
			SplitCoin: func() bool { return false }})
		b := &batches{}
		var err error
		if sequential {
			err = p.expandSequential(t.Context(), b)
		} else {
			err = p.expandRange(t.Context(), Range{lo: "a/x", after: "a/x\x01", open: true, id: 1, born: fromSeed}, b)
		}
		if st := p.Stats(); err != nil || len(b.rowsOf()) != 0 || !f.told() || st.Get(cEndGroupChecks) != 0 {
			t.Errorf("sequential %v: err %v, rows %v, lie told %v, group checks %d: want an exact end, nothing emitted or confirmed",
				sequential, err, sizes(b.rowsOf()), f.told(), st.Get(cEndGroupChecks))
		}
	}
}

// TestEndCheckLastKeyManyVersions: on a correct store the scope's last key
// b has more versions than EmptyChainLive pages of the page size. The
// range lists them, an open group, and the confirmation lists them again
// from b's first version to find the chain's last: exact, one request a
// page and one past the last, and every page of the confirmation is
// progress for the watchdog (its rows are ones the chain listed), where
// past EmptyChainLive pages a page of one key alone would not be.
func TestEndCheckLastKeyManyVersions(t *testing.T) {
	const versions = EmptyChainLive + 100
	v := newVersioned([]string{"a/1", "b"}, func(i int) int { return 1 + (versions-1)*i }, 1) // b: rows 1..versions
	rows, st, err := listLastKey(t, "open", v.fetch, nil, 1)
	if err != nil || len(rows) != versions || st.Get(cEndGroupChecks) != 1 || st.Get(cEndGroupRequests) != versions {
		t.Fatalf("err %v, %d of %d rows, checks %d, requests %d: want exact, one check of %d requests", err, len(rows), versions,
			st.Get(cEndGroupChecks), st.Get(cEndGroupRequests), versions)
	}
	// The confirmation alone, as the range made it: b's group open, its last
	// row on the final page.
	p := endGroupEngine(t, v.fetch, Options{Workers: 1, PageSize: 1})
	g := groups[Object]{open: true, run: versions - 1, tail: sizeID(&v.rows[versions-1].Data)}
	before := p.frontier.Load()
	got, err := p.wholeGroup(t.Context(), 0, &g, v.rows[versions:], "b", "b")
	st = p.Stats()
	if err != nil || got != ends || p.frontier.Load()-before != st.Get(cEndGroupRequests) || st.Get(cEmptyChainPages) != 0 {
		t.Fatalf("verdict %v, err %v, requests %d, progress %d, uncounted pages %d: want ends, every page progress", got, err,
			st.Get(cEndGroupRequests), p.frontier.Load()-before, st.Get(cEmptyChainPages))
	}
}

// TestEndCheckRestartsAlternate: a grouped store with no head or ordinal
// guard makes a range restart after b, then after a, then after b, with
// nothing emitted: b's version is held, c's versions are cut on the final
// page (dropped, the range goes on after b), the page after b is empty and
// final while asking again lists c (b dropped, the range goes on after a),
// and again. The restarts are after different keys, but the range has
// emitted nothing since the first: after as many as the end check asks
// again it stops with omitted_keys, in a bounded number of requests.
func TestEndCheckRestartsAlternate(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	b1, c2, c3 := Row{Key: "b", Data: Object{Size: 1}}, Row{Key: "c", Data: Object{Size: 2}}, Row{Key: "c", Data: Object{Size: 3}}
	var mu sync.Mutex
	afterB := 0
	store := func(_ context.Context, q *Query) (*Page[Object], error) {
		mu.Lock()
		defer mu.Unlock()
		switch {
		case q.Prefix == "" && q.Token == "" && q.After == "a":
			return &Page[Object]{Rows: []Row{b1}, Truncated: true, Token: "b1"}, nil
		case q.Prefix == "" && q.Token == "b1":
			return &Page[Object]{Rows: []Row{c2}}, nil // c3 cut
		case q.Prefix == "c" && q.Token == "":
			return &Page[Object]{Rows: []Row{c2}, Truncated: true, Token: "c2"}, nil
		case q.Prefix == "c" && q.Token == "c2":
			return &Page[Object]{Rows: []Row{c3}}, nil
		case q.Prefix == "" && q.Token == "" && q.After == "b":
			// The range's restart after b gets an empty final page; the
			// claim asked again after b lists c.
			if afterB++; afterB%2 == 0 {
				return &Page[Object]{Rows: []Row{c2}, Truncated: true, Token: "c2"}, nil
			}
			return &Page[Object]{}, nil
		case q.Prefix == "" && q.Token == "" && q.After == "c":
			return &Page[Object]{}, nil // the ladder: nothing after c
		}
		return nil, fmt.Errorf("unexpected request %+v", *q)
	}
	fetch, calls := lieAt(store, 200)
	p := endGroupEngine(t, fetch, Options{Workers: 1, PageSize: 1, SplitCoin: func() bool { return false }})
	b := &batches{}
	err := p.expandRange(t.Context(), Range{lo: "a", open: true, id: 1, born: fromSeed}, b)
	if !errors.Is(err, source.ErrOmitted) || !strings.Contains(err.Error(), "times in a row") || len(b.rowsOf()) != 0 {
		t.Fatalf("err %v, rows %v, %d requests: want omitted_keys after a bounded number of restarts, nothing emitted", err, sizes(b.rowsOf()),
			calls.Load())
	}
}

// TestEndCheckGroupsNeedID: a grouped listing with the end check has no
// way to confirm a final page's last key without a row identity: the
// engine refuses to build rather than guess.
func TestEndCheckGroupsNeedID(t *testing.T) {
	_, err := New(Options{}, Description[Object]{Target: "test", Listing: Listing, Groups: true, Unbounded: true, Detach: groupSchema.Detach}, nil)
	if err == nil || !strings.Contains(err.Error(), "GroupID") {
		t.Fatalf("err %v: want a refusal naming Description.GroupID", err)
	}
}

// TestEndCheckLastKeyVersionsDeleted: a page the service calls final cuts
// b's versions, the scope's last key, and then, before the confirmation, a
// version of b is deleted (a version delete or a lifecycle expiry). One
// the chain holds before its last (b1): the confirmation still finds the
// chain's last (b2) and the cut version after it, where a count of them
// would match. The chain's last version itself (b2, or b3 of an open
// group): whether the page cut b cannot be told, and it is answered as a
// cut. A range lists b again and is exact as b stands then; a group
// emitted in part, or a resumed sequential chain, stops.
func TestEndCheckLastKeyVersionsDeleted(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	first := func(q *Query) bool { return q.Prefix == "" && q.Delimiter == "" && q.After == "a/1" && q.Token == "" }
	for _, tc := range []struct {
		name     string
		page     int
		versions int
		match    func(q *Query) bool
		cut      func(rows []Row) []Row // the final page's rows
		left     []int                  // the rows of the store after the delete
		want     []int64                // a range's rows; nil: every chain stops
		gone     bool                   // the chain's last version is deleted
	}{
		{"a version before the chain's last", 10, 3, first, func(r []Row) []Row { return r[1:3] }, []int{0, 2, 3}, []int64{2, 3}, false},
		{"the chain's last", 10, 3, first, func(r []Row) []Row { return r[1:3] }, []int{0, 1, 3}, []int64{1, 3}, true},
		{"the open group's last", 1, 4, func(q *Query) bool { return q.Prefix == "" && q.Token == "3" },
			func(r []Row) []Row { return r[3:4] }, []int{0, 1, 2, 4}, nil, true},
	} {
		for _, name := range lastKeyChains {
			v := newVersioned([]string{"a/1", "b"}, func(i int) int { return 1 + (tc.versions-1)*i }, 1)
			after := &versioned{}
			for _, i := range tc.left {
				after.rows = append(after.rows, v.rows[i])
			}
			f := &lying{versioned: v, match: tc.match, page: func(v *versioned) *Page[Object] { return &Page[Object]{Rows: slices.Clone(tc.cut(v.rows))} }}
			fetch, calls := lieAt(func(ctx context.Context, q *Query) (*Page[Object], error) {
				if f.told() {
					return after.fetch(ctx, q)
				}
				return f.fetch(ctx, q)
			}, 200)
			rows, st, err := listLastKey(t, name, fetch, nil, tc.page)
			stops := tc.want == nil || name == "sequential"
			gone := st.Get(cEndGroupAnchorGone)
			if !f.told() || stops && (!errors.Is(err, source.ErrOmitted) || st.Get(cEndCutEmitted) != 1) ||
				!stops && (err != nil || !slices.Equal(sizes(rows), tc.want)) || tc.gone != (gone > 0) || !tc.gone && st.Get(cEndGroupsCut) == 0 {
				t.Errorf("%s, %s: err %v, rows %v, %d requests, cut %d, anchor gone %d, cut emitted %d: want %v (nil: a stop)", tc.name, name,
					err, sizes(rows), calls.Load(), st.Get(cEndGroupsCut), gone, st.Get(cEndCutEmitted), tc.want)
			}
		}
	}
}

// TestEndCheckResumedSequentialVersions: a resumed sequential versions
// chain, which emits each page whole, never takes a final page that keys
// follow as its end: the run stops with omitted_keys. On a correct store
// it lists exactly.
func TestEndCheckResumedSequentialVersions(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	v := newVersioned([]string{"a", "b", "c"}, func(int) int { return 2 }, 1)
	for _, lie := range []bool{false, true} {
		f := &lying{versioned: v, page: func(v *versioned) *Page[Object] { return &Page[Object]{Rows: []Row{v.rows[2]}} }} // b's newest only
		if lie {
			f.match = func(q *Query) bool { return q.After == "a" && q.Token == "" }
		}
		p := endGroupEngine(t, f.fetch, Options{Workers: 1, PageSize: 10, Sequential: true, Resume: &Resume{After: "a"}})
		b := &batches{}
		err := p.expandSequential(t.Context(), b)
		st := p.Stats()
		switch {
		case lie && (!errors.Is(err, source.ErrOmitted) || st.Get(cEndCutEmitted) != 1 || st.Get(cEndOmitted) != 0):
			t.Fatalf("a lying store: err %v, rows %v, cut %d, omitted %d: want omitted_keys, counted as a cut",
				err, sizes(b.rowsOf()), st.Get(cEndCutEmitted), st.Get(cEndOmitted))
		case !lie && (err != nil || !slices.Equal(sizes(b.rowsOf()), []int64{2, 3, 4, 5})):
			t.Fatalf("a correct store: err %v, rows %v", err, sizes(b.rowsOf()))
		}
	}
}

// aged sets each listed key's Size, which the test's Modified reads as
// its time: the young keys now, the others long before the run.
type aged struct {
	*sorted
	young map[string]bool
}

func (a *aged) List(ctx context.Context, in *keyrangetest.ListInput) (*keyrangetest.Page, error) {
	out, err := a.sorted.List(ctx, in)
	if err != nil {
		return nil, err
	}
	for i := range out.Contents {
		out.Contents[i].Size = 1
		if a.young[out.Contents[i].Key] {
			out.Contents[i].Size = time.Now().UnixMicro()
		}
	}
	return out, nil
}

// TestEndCheckYoungRowsHideOlder: young keys first do not hide an older
// key behind them, on a search's first page or on the pages it reads on
// (page size 1: the older key b/z on the thirteenth): in a ladder's step
// (no floor), and in the claim asked again after a young witness (a floor
// stands for the ladder). The older key proves the claim wrong, and the
// chain goes on. Without one, the answer asked again that reaches the
// young witness c/9, pages on, settles the claim: it stands.
func TestEndCheckYoungRowsHideOlder(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	young := map[string]bool{"c/9": true}
	var burst []string
	for i := range 12 {
		k := "b/" + string(rune('a'+i))
		burst, young[k] = append(burst, k), true
	}
	for _, page := range []int{1000, 1} {
		for _, tc := range []struct {
			witness, floor string
			older          bool // b/z, from before the run, follows the young keys
		}{
			{"", "", true}, {"c/9", "", true}, // the ladder's step reads on
			{"c/9", "a/1", true}, {"c/9", "a/1", false}, // the claim asked again reads on
		} {
			keys := append([]string{"a/1", "a/2", "a/3", "c/9"}, burst...)
			if tc.older {
				keys = append(keys, "b/z")
			}
			api := &aged{newSorted(keys, false, 1), young}
			p, err := New(Options{Workers: 1, PageSize: page}, Description[Object]{Target: "test", Listing: Listing, Unbounded: true,
				Modified: func(o *Object) int64 { return o.Size }}, fetchFrom(api))
			if err != nil {
				t.Fatal(err)
			}
			if tc.witness != "" {
				p.witness(0, &Page[Object]{Rows: []Row{{Key: tc.witness, Data: Object{Size: time.Now().UnixMicro()}}}})
			}
			if tc.floor != "" {
				lower(&p.seen[0].floor, tc.floor)
			}
			more, _, err := checkEndOnce(t.Context(), p, &Query{After: "a/1", Max: page}, &Page[Object]{Rows: []Row{{Key: "a/3"}}}, "a/1")
			// Without b/z the answer asked again reaches c/9: settled, not
			// counted as an answer of new writes alone.
			settled := int64(0)
			if tc.floor != "" && !tc.older {
				settled = 1
			}
			if st := p.Stats(); err != nil || more != tc.older || tc.floor != "" && st.Get(cEndLadders) != 0 ||
				st.Get(cEndYoungSettled) != settled || settled == 1 && st.Get(cEndNewWrites) != 0 || page == 1 && st.Get(cEndYoungPages) == 0 {
				t.Errorf("page %d, witness %q, floor %q, older %v: more %v, err %v, ladders %d, settled %d, new writes %d, young pages %d: "+
					"want more %v (b/z after the claim found)", page, tc.witness, tc.floor, tc.older, more, err, st.Get(cEndLadders),
					st.Get(cEndYoungSettled), st.Get(cEndNewWrites), st.Get(cEndYoungPages), tc.older)
			}
		}
	}
}

// TestEndCheckYoungNewestVersion: a witness whose newest versions are
// young but which has an older one is a witness from before the run, also
// where the older one lies pages past the first (six young versions at
// page size 1): a store that answers the claim again with the young
// version alone, final, still omits the older one, and the run stops: an
// omission, not an end left unconfirmed.
func TestEndCheckYoungNewestVersion(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	for _, tc := range []struct{ young, page int }{{1, 10}, {6, 1}} {
		v := newVersioned([]string{"a", "c"}, func(i int) int { return 1 + tc.young*i }, 1) // c: rows 1..young (newest, young), then one old
		f := &lying{versioned: v}
		p, err := New(Options{Workers: 1, PageSize: tc.page}, Description[Object]{Target: "test", Listing: Listing, Groups: true, Unbounded: true, GroupID: sizeID,
			Detach: groupSchema.Detach, Modified: func(o *Object) int64 {
				if o.Size >= 1 && o.Size <= int64(tc.young) {
					return time.Now().UnixMicro()
				}
				return 1
			}}, func(ctx context.Context, q *Query) (*Page[Object], error) {
			if q.After == "a" && q.Token == "" && q.Prefix == "" {
				return &Page[Object]{Rows: []Row{v.rows[1]}}, nil // c's newest version, final: the older ones omitted
			}
			return f.fetch(ctx, q)
		})
		if err != nil {
			t.Fatal(err)
		}
		p.witness(0, &Page[Object]{Rows: v.rows[1:]})
		more, _, err := checkEndOnce(t.Context(), p, &Query{After: "a", Max: 10}, &Page[Object]{}, "a")
		if st := p.Stats(); !errors.Is(err, source.ErrOmitted) || st.Get(cEndOmitted) != 1 || st.Get(cEndUnconfirmed) != 0 {
			t.Errorf("%d young versions, page %d: more %v, err %v, omitted %d, unconfirmed %d: want omitted_keys, c's older version is not listed",
				tc.young, tc.page, more, err, st.Get(cEndOmitted), st.Get(cEndUnconfirmed))
		}
	}
}

// TestEndCheckYoungOpenGroupStops: a range whose versions of b span pages
// (an open group, emitted in part) gets a page the service calls final
// inside them, and only young keys follow b, more pages of them than the
// check reads (the ladder's step runs out). Listing on would list b again,
// which the range cannot: the run stops, the end not confirmed and no
// omission claimed (end_check.unconfirmed, not end_check.cut_emitted), and
// the range has not listed on (end_check.young_continued 0).
func TestEndCheckYoungOpenGroupStops(t *testing.T) {
	keys := []string{"a", "b"}
	for i := range youngPages + 4 {
		keys = append(keys, fmt.Sprintf("c/%02d", i))
	}
	v := newVersioned(keys, func(i int) int { return []int{1, 4}[min(i, 1)] }, 1) // a: row 0; b: rows 1-4; c/NN: one each, young
	f := &lying{versioned: v, match: func(q *Query) bool { return q.Token == "3" },
		page: func(v *versioned) *Page[Object] { return &Page[Object]{Rows: []Row{v.rows[3]}} }} // b's third version, final
	p, err := New(Options{Workers: 1, PageSize: 1, SplitCoin: func() bool { return false }}, Description[Object]{Target: "test",
		Listing: Listing, Groups: true, Unbounded: true, GroupID: sizeID, Detach: groupSchema.Detach, Modified: func(o *Object) int64 {
			if o.Size >= 5 {
				return time.Now().UnixMicro()
			}
			return 1
		}}, f.fetch)
	if err != nil {
		t.Fatal(err)
	}
	b := &batches{}
	err = p.expandRange(t.Context(), Range{lo: "a", open: true, id: 1, born: fromSeed}, b)
	st := p.Stats()
	if !errors.Is(err, source.ErrOmitted) || !strings.Contains(err.Error(), "could not be confirmed") || !f.done ||
		st.Get(cEndUnconfirmed) != 1 || st.Get(cEndCutEmitted) != 0 || st.Get(cEndYoungContinued) != 0 || st.Get(cEndRanOutLadder) != 1 {
		t.Fatalf("err %v, rows %v, lie told %v, unconfirmed %d, cut %d, continued %d, ladder ran out %d: want the run stopped, the end not "+
			"confirmed, without listing on", err, sizes(b.rowsOf()), f.done, st.Get(cEndUnconfirmed), st.Get(cEndCutEmitted),
			st.Get(cEndYoungContinued), st.Get(cEndRanOutLadder))
	}
}

// TestEndCheckGroupedResumeSuppressedOnly: a range resumed after a key the
// provider refuses as a bound (a/\x01, listed from a/) whose first page
// holds only that key's versions, suppressed as published, and is
// truncated, then an empty final page: the claim is after the key the chain
// listed, not after a/, so a/\x01 is no witness past it, and the range ends
// with nothing emitted, in a few requests (it was asked after a/ again and
// again, without end). Where b follows and the store keeps ending the
// listing there, the run stops with omitted_keys, as surely.
func TestEndCheckGroupedResumeSuppressedOnly(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	for _, keys := range [][]string{{"a/\x01"}, {"a/\x01", "b"}} {
		v := newVersioned(keys, func(i int) int { return 2 - i }, 1) // a/\x01: rows 0 and 1
		var calls atomic.Int64
		fetch := func(ctx context.Context, q *Query) (*Page[Object], error) {
			if calls.Add(1) > 50 {
				return nil, errors.New("request loop")
			}
			switch {
			case q.Token == "t":
				return &Page[Object]{}, nil // an empty final page, b omitted
			case q.Prefix == "" && q.After == "a/" && q.Token == "":
				return &Page[Object]{Rows: slices.Clone(v.rows[:2]), Truncated: true, Token: "t"}, nil
			}
			return v.fetch(ctx, q)
		}
		p := endGroupEngine(t, fetch, Options{Workers: 1, PageSize: 2, Resume: &Resume{After: "a/\x01"},
			SplitCoin: func() bool { return false }})
		b := &batches{}
		err := p.expandRange(t.Context(), Range{lo: "a/", after: "a/\x01", open: true, id: 1, born: fromSeed}, b)
		if omits := len(keys) > 1; omits && !errors.Is(err, source.ErrOmitted) || !omits && err != nil || len(b.rowsOf()) != 0 {
			t.Errorf("keys %q: err %v, rows %v, %d requests: want the range ended (omitted_keys where b is omitted), nothing emitted",
				keys, err, sizes(b.rowsOf()), calls.Load())
		}
	}
}
