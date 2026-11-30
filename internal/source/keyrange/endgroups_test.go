// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package keyrange

import (
	"context"
	"errors"
	"slices"
	"strings"
	"sync"
	"testing"
	"time"

	"github.com/varveio/swath/internal/source"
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
