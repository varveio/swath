// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package keyrange

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange/keyrangetest"
)

// lying answers through v, except the first request lie matches, which
// gets lie's page instead: a service that ends a listing early once.
type lying struct {
	*versioned
	match func(q *Query) bool
	page  func(v *versioned) *Page[Object]
	mu    sync.Mutex
	done  bool
}

func (f *lying) fetch(ctx context.Context, q *Query) (*Page[Object], error) {
	f.mu.Lock()
	hit := !f.done && f.match != nil && f.match(q)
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
	p, err := New(opt, Description[Object]{Target: "test", Listing: Listing, Groups: true, Unbounded: true, Detach: groupSchema.Detach,
		AcceptBound: func(s string) bool {
			return SafeKey(s) && !strings.ContainsFunc(s, func(r rune) bool { return r < 0x20 })
		},
		Size: func(o *Object) int64 { return o.Size }}, f)
	if err != nil {
		t.Fatal(err)
	}
	return p
}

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
	p.witness(&Page[Object]{Rows: []Row{v.rows[4]}}) // c, listed by the range above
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
		switch {
		case lie && !errors.Is(err, source.ErrOmitted):
			t.Fatalf("a lying store: err %v, rows %v: want omitted_keys", err, sizes(b.rowsOf()))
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
				p.witness(&Page[Object]{Rows: []Row{{Key: tc.witness, Data: Object{Size: time.Now().UnixMicro()}}}})
			}
			if tc.floor != "" {
				lower(&p.seen.floor, tc.floor)
			}
			more, _, err := checkEndOnce(t.Context(), p, &Query{After: "a/1", Max: page}, &Page[Object]{Rows: []Row{{Key: "a/3"}}}, "a/1")
			if st := p.Stats(); err != nil || more != tc.older || tc.floor != "" && st.Get(cEndLadders) != 0 {
				t.Errorf("page %d, witness %q, floor %q, older %v: more %v, err %v, ladders %d: want more %v (b/z after the claim found)",
					page, tc.witness, tc.floor, tc.older, more, err, st.Get(cEndLadders), tc.older)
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
		p, err := New(Options{Workers: 1, PageSize: tc.page}, Description[Object]{Target: "test", Listing: Listing, Groups: true, Unbounded: true,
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
		p.witness(&Page[Object]{Rows: v.rows[1:]})
		more, _, err := checkEndOnce(t.Context(), p, &Query{After: "a", Max: 10}, &Page[Object]{}, "a")
		if st := p.Stats(); !errors.Is(err, source.ErrOmitted) || st.Get(cEndOmitted) != 1 || st.Get(cEndUnconfirmed) != 0 {
			t.Errorf("%d young versions, page %d: more %v, err %v, omitted %d, unconfirmed %d: want omitted_keys, c's older version is not listed",
				tc.young, tc.page, more, err, st.Get(cEndOmitted), st.Get(cEndUnconfirmed))
		}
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
