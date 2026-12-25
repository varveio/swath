// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package keyrange

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
)

// allowedPrefix reports whether reqPrefix starts with one of allowed.
func allowedPrefix(reqPrefix string, allowed []string) bool {
	for _, a := range allowed {
		if strings.HasPrefix(reqPrefix, a) {
			return true
		}
	}
	return false
}

// guardedFetch wraps inner and refuses (with 403 access_denied) any request
// whose Prefix does not start with one of allowed, recording every refused
// prefix.
func guardedFetch[P any](inner Fetch[P], allowed []string) (Fetch[P], func() []string) {
	var mu sync.Mutex
	var refused []string
	fetch := func(ctx context.Context, q *Query) (*Page[P], error) {
		if !allowedPrefix(q.Prefix, allowed) {
			mu.Lock()
			refused = append(refused, q.Prefix)
			mu.Unlock()
			return nil, &objhttp.Failure{Class: objhttp.ClassAccessDenied, Status: 403, Cause: fmt.Errorf("prefix %q is not allowed", q.Prefix)}
		}
		return inner(ctx, q)
	}
	return fetch, func() []string {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(refused)
	}
}

// recordedQuery holds the exported wire fields of Query for exact comparison.
type recordedQuery struct {
	Prefix    string
	Delimiter string
	After     string
	Through   string
	Bounded   bool
	Token     string
	Max       int
	Probe     bool
}

func recordFetch[P any](inner Fetch[P]) (Fetch[P], func() []recordedQuery) {
	var mu sync.Mutex
	var qs []recordedQuery
	fetch := func(ctx context.Context, q *Query) (*Page[P], error) {
		mu.Lock()
		qs = append(qs, recordedQuery{
			Prefix:    q.Prefix,
			Delimiter: q.Delimiter,
			After:     q.After,
			Through:   q.Through,
			Bounded:   q.Bounded,
			Token:     q.Token,
			Max:       q.Max,
			Probe:     q.Probe,
		})
		mu.Unlock()
		return inner(ctx, q)
	}
	return fetch, func() []recordedQuery {
		mu.Lock()
		defer mu.Unlock()
		return slices.Clone(qs)
	}
}

func cmpBool(a, b bool) int {
	switch {
	case a == b:
		return 0
	case !a:
		return -1
	default:
		return 1
	}
}

// sortQueries puts recorded queries in a deterministic total order over every
// wire field (including Through, Bounded and Probe) for multiset comparison.
func sortQueries(qs []recordedQuery) []recordedQuery {
	out := slices.Clone(qs)
	slices.SortFunc(out, func(a, b recordedQuery) int {
		if c := strings.Compare(a.Prefix, b.Prefix); c != 0 {
			return c
		}
		if c := strings.Compare(a.Delimiter, b.Delimiter); c != 0 {
			return c
		}
		if c := strings.Compare(a.After, b.After); c != 0 {
			return c
		}
		if c := strings.Compare(a.Through, b.Through); c != 0 {
			return c
		}
		if c := cmpBool(a.Bounded, b.Bounded); c != 0 {
			return c
		}
		if c := strings.Compare(a.Token, b.Token); c != 0 {
			return c
		}
		if a.Max != b.Max {
			return a.Max - b.Max
		}
		return cmpBool(a.Probe, b.Probe)
	})
	return out
}

func filterByPrefixes(keys, prefixes []string) []string {
	var out []string
	for _, k := range keys {
		if allowedPrefix(k, prefixes) {
			out = append(out, k)
		}
	}
	return out
}

// TestOrdinaryBucketProbeOnlyDifference verifies that on an ordinary bucket
// that allows the shared prefix, ResolvePrefixes sends exactly one small probe
// (Max=1, no delimiter) and then the engine sends the exact same requests as a
// run without disjoint prefixes. A run without disjoint prefixes sends no probe.
func TestOrdinaryBucketProbeOnlyDifference(t *testing.T) {
	var keys []string
	for _, folder := range []string{"raw/2025/", "raw/20255/", "raw/2027/"} {
		for sub := range 3 {
			for i := range 20 {
				keys = append(keys, fmt.Sprintf("%ssub%d/obj-%04d", folder, sub, i))
			}
		}
	}
	slices.Sort(keys)
	prefixes := []string{"raw/2025/", "raw/2026/", "raw/2027/"}
	allShared := filterByPrefixes(keys, []string{"raw/202"})
	sharedPrior := priorOf(allShared, 17)
	sharedPrior.Scope = "raw/202"

	runOnce := func(opt Options, workers int, resolve []string) ([]string, []recordedQuery, Stats, []string) {
		api := newSorted(keys, true, 7)
		api.PageCap = opt.PageSize
		fetch, queries := recordFetch(fetchFrom(api))
		opt.Workers = workers
		p, err := New(opt, Description[Object]{
			Target:    "s3://example-bucket/raw/202",
			Listing:   Listing,
			Unbounded: true,
			Size:      func(o *Object) int64 { return o.Size },
		}, fetch)
		if err != nil {
			t.Fatal(err)
		}
		if resolve != nil {
			if err := p.ResolvePrefixes(context.Background(), resolve); err != nil {
				t.Fatal(err)
			}
		}
		c := &collect{}
		if _, err := order.Run[Range, Object](context.Background(), p, c, &Schema, order.Options{Workers: workers, Budget: 1 << 20}); err != nil {
			t.Fatal(err)
		}
		return keysOf(c.rows), queries(), p.Stats(), p.ListedPrefixes()
	}

	wantProbe := recordedQuery{Prefix: "raw/202", Max: 1, Probe: true}
	for _, tc := range []struct {
		name    string
		workers int
		opt     func() Options
	}{
		{"plain/w1", 1, func() Options { return Options{Prefix: "raw/202", PageSize: 7} }},
		{"seed/w1", 1, func() Options { return Options{Prefix: "raw/202", Seed: true, PageSize: 7} }},
		{"streaming plan/w1", 1, func() Options {
			return Options{
				Prefix: "raw/202", PageSize: 7, TilePages: 2,
				Prior: &source.Prior{Source: "dataset", Scope: "raw/202", Counted: true, Stream: &stream{cuts: sharedPrior.Cuts, seed: 1}},
			}
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			k0, q0, _, _ := runOnce(tc.opt(), tc.workers, nil)
			k1, q1, st1, listed := runOnce(tc.opt(), tc.workers, prefixes)
			if !slices.Equal(k1, k0) {
				t.Fatalf("keys differ: %d vs %d", len(k1), len(k0))
			}
			if len(q1) == 0 || q1[0] != wantProbe {
				t.Fatalf("first request = %+v, want probe %+v", q1[0], wantProbe)
			}
			probes := 0
			for _, q := range q1 {
				if q == wantProbe {
					probes++
				}
			}
			if probes != 1 {
				t.Fatalf("%d shared-prefix probes, want 1: %+v", probes, q1)
			}
			// Whether the end check asks again depends on timing in any
			// seeded run, so its one-key requests are not compared.
			endCheck := func(q recordedQuery) bool { return q.Max == 1 }
			q0, q1 = slices.DeleteFunc(q0, endCheck), slices.DeleteFunc(q1, endCheck)
			if !slices.Equal(sortQueries(q1), sortQueries(q0)) {
				t.Fatalf("post-probe requests differ:\nwith probe:    %+v\nwithout probe: %+v", sortQueries(q1), sortQueries(q0))
			}
			if listed != nil {
				t.Fatalf("ListedPrefixes() = %q, want nil", listed)
			}
			if st1.Counters.On("narrowed_prefixes") {
				t.Fatal("narrowed_prefixes feature enabled on ordinary bucket")
			}
		})
	}

	// A run without disjoint prefixes sends no probe at all.
	t.Run("no prefixes sends no probe", func(t *testing.T) {
		k0, q0, _, _ := runOnce(Options{Prefix: "raw/202", Seed: true, SeedFirstPage: true, PageSize: 7}, 1, nil)
		k1, q1, _, _ := runOnce(Options{Prefix: "raw/202", Seed: true, SeedFirstPage: true, PageSize: 7}, 1, []string{})
		if !slices.Equal(k1, k0) {
			t.Fatalf("keys differ: %d vs %d", len(k1), len(k0))
		}
		// The first data page races the seed, so two such runs may differ in
		// their later requests: only the probe is looked for.
		if slices.Contains(q0, wantProbe) || slices.Contains(q1, wantProbe) {
			t.Fatalf("a probe was sent: %+v", q1)
		}
	})
}

// TestProbeNonAccessDeniedErrorFails verifies that any error other than
// access_denied on the probe fails the run (without switching), while
// transient errors follow the engine's normal requeue retry path.
func TestProbeNonAccessDeniedErrorFails(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	prefixes := []string{"raw/2025/", "raw/2026/"}

	t.Run("not_found fails without switching", func(t *testing.T) {
		var requested []string
		fetch := func(ctx context.Context, q *Query) (*Page[Object], error) {
			requested = append(requested, q.Prefix)
			return nil, &objhttp.Failure{Class: objhttp.ClassNotFound, Status: 404, Cause: errors.New("NoSuchBucket")}
		}
		p, err := New(Options{Prefix: "raw/202", Workers: 4},
			Description[Object]{Target: "s3://example-bucket/raw/202", Listing: Listing}, fetch)
		if err != nil {
			t.Fatal(err)
		}
		err = p.ResolvePrefixes(context.Background(), prefixes)
		if err == nil {
			t.Fatal("ResolvePrefixes succeeded on 404")
		}
		if f := objhttp.Normalize(err); f == nil || f.Class != objhttp.ClassNotFound {
			t.Fatalf("error %v, want not_found", err)
		}
		if !slices.Equal(requested, []string{"raw/202"}) {
			t.Fatalf("requested = %q, want [raw/202]", requested)
		}
		if listed := p.ListedPrefixes(); listed != nil {
			t.Fatalf("ListedPrefixes() = %q, want nil", listed)
		}
	})

	t.Run("transient error retries and stays single-prefix", func(t *testing.T) {
		var attempts atomic.Int32
		fetch := func(ctx context.Context, q *Query) (*Page[Object], error) {
			if attempts.Add(1) == 1 {
				return nil, &objhttp.ExhaustedError{Err: &objhttp.Failure{Class: objhttp.ClassThrottle, Status: 503, Transient: true, Cause: errors.New("slow down")}}
			}
			return &Page[Object]{Rows: []Row{{Key: "raw/2025/a"}}}, nil
		}
		p, err := New(Options{Prefix: "raw/202", Workers: 4},
			Description[Object]{Target: "s3://example-bucket/raw/202", Listing: Listing, Requeue: objhttp.Requeue}, fetch)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.ResolvePrefixes(context.Background(), prefixes); err != nil {
			t.Fatalf("ResolvePrefixes failed after transient retry: %v", err)
		}
		if attempts.Load() != 2 {
			t.Fatalf("attempts = %d, want 2", attempts.Load())
		}
		if listed := p.ListedPrefixes(); listed != nil {
			t.Fatalf("ListedPrefixes() = %q, want nil", listed)
		}
	})
}

// TestRefusedSharedPrefixListsFully: when the probe of the shared prefix
// returns access_denied, ResolvePrefixes configures the engine for the
// disjoint prefixes; the shared prefix is asked exactly once (the probe) and
// the listing produces the exact same rows as an unrestricted oracle.
func TestRefusedSharedPrefixListsFully(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()

	var keys []string
	for _, folder := range []string{"raw/2024/", "raw/2025/", "raw/20255/", "raw/2026/", "raw/2027/", "raw/2028/"} {
		if folder == "raw/2026/" {
			continue // empty prefix among several
		}
		for sub := range 4 {
			for i := range 35 {
				keys = append(keys, fmt.Sprintf("%ssub%d/obj-%04d", folder, sub, i))
			}
		}
	}
	keys = append(keys,
		"raw/2025/",         // exact folder-marker key equal to prefix
		"raw/2025/é/item-1", // UTF-8
		"raw/2025/è/item-0", // UTF-8 sharing lead byte
		"raw/2025/odd\x01k", // control character (unsafe start bound)
		"raw/2027/odd\x01a",
		"raw/2027/odd\x01b",
	)
	keys = slices.Compact(slices.Sorted(slices.Values(keys)))
	prefixes := []string{"raw/2025/", "raw/2026/", "raw/2027/"}
	want := filterByPrefixes(keys, prefixes)

	allShared := filterByPrefixes(keys, []string{"raw/202"})
	sharedPrior := priorOf(allShared, 17)
	sharedPrior.Scope = "raw/202"
	uncountedPrior := *sharedPrior
	uncountedPrior.Counted = false

	for _, tc := range []struct {
		name      string
		opt       Options
		unbounded bool
		inclusive bool
		workers   int
	}{
		{"plain small pages", Options{Prefix: "raw/202", PageSize: 7}, false, false, 8},
		{"seed+firstPage+structure+unbounded", Options{Prefix: "raw/202", Seed: true, SeedFirstPage: true, Structure: StructureOn, PageSize: 7}, true, false, 8},
		{"seed without firstPage", Options{Prefix: "raw/202", Seed: true, SeedFirstPage: false, PageSize: 7}, true, false, 8},
		{"inclusive start (GCS-like)", Options{Prefix: "raw/202", Seed: true, SeedFirstPage: true, Structure: StructureAuto, PageSize: 7}, false, true, 8},
		{"one worker no seed", Options{Prefix: "raw/202", PageSize: 5}, true, false, 1},
		{"forced splits", Options{Prefix: "raw/202", PageSize: 7, SplitCoin: func() bool { return true }}, true, false, 4},
		{"prior uncounted cut slice with gap cuts", Options{Prefix: "raw/202", PageSize: 7, Prior: &uncountedPrior}, true, false, 8},
		{"prior counted cut slice with gap cuts", Options{Prefix: "raw/202", PageSize: 7, Prior: sharedPrior}, true, false, 8},
		{"prior streaming plan with gap cuts", Options{Prefix: "raw/202", PageSize: 7, TilePages: 2,
			Prior: &source.Prior{Source: "dataset", Scope: "raw/202", Counted: true, Stream: &stream{cuts: sharedPrior.Cuts, seed: 1}}}, true, false, 8},
	} {
		t.Run(tc.name, func(t *testing.T) {
			var inner Fetch[Object]
			if tc.inclusive {
				inner = (&inclusive{keys: keys, bounded: true, pageCap: tc.opt.PageSize}).fetch
			} else {
				api := newSorted(keys, true, 7)
				api.PageCap = tc.opt.PageSize
				inner = fetchFrom(api)
			}
			fetch, refused := guardedFetch(inner, prefixes)
			opt := tc.opt
			opt.Workers = tc.workers
			p, err := New(opt, Description[Object]{
				Target:         "s3://example-bucket/raw/202",
				Listing:        Listing,
				StartInclusive: tc.inclusive,
				Unbounded:      tc.unbounded,
				Size:           func(o *Object) int64 { return o.Size },
			}, fetch)
			if err != nil {
				t.Fatal(err)
			}
			if err := p.ResolvePrefixes(context.Background(), prefixes); err != nil {
				t.Fatalf("ResolvePrefixes: %v", err)
			}
			c := &collect{}
			if _, err := order.Run[Range, Object](context.Background(), p, c, &Schema, order.Options{Workers: tc.workers, Budget: 1 << 20}); err != nil {
				t.Fatalf("order.Run: %v (refused prefixes: %q)", err, refused())
			}
			if bad := refused(); !slices.Equal(bad, []string{"raw/202"}) {
				t.Fatalf("refused requests = %q, want exactly [raw/202]", bad)
			}
			if got := keysOf(c.rows); !slices.Equal(got, want) {
				t.Fatalf("listed %d keys, want %d", len(got), len(want))
			}
			st := p.Stats()
			if !st.Counters.On("narrowed_prefixes") || st.Get(cNarrowedPrefixes) != int64(len(prefixes)) {
				t.Fatalf("narrowed.prefixes = %d (on=%v), want %d", st.Get(cNarrowedPrefixes), st.Counters.On("narrowed_prefixes"), len(prefixes))
			}
			if st.Get(cSeedRequests) != 0 {
				t.Fatalf("multi-prefix run sent %d seed requests, want 0", st.Get(cSeedRequests))
			}
			if listed := p.ListedPrefixes(); !slices.Equal(listed, prefixes) {
				t.Fatalf("ListedPrefixes() = %q, want %q", listed, prefixes)
			}
		})
	}

	// Group mode (versions) with multi-page hot keys across disjoint prefixes.
	t.Run("groups (versions)", func(t *testing.T) {
		v := newVersioned(keys, func(i int) int {
			if i%29 == 0 {
				return 15 // spans multiple pages of size 5
			}
			return 1 + i%3
		}, 3)
		var wantRows []Row
		for _, r := range v.rows {
			if allowedPrefix(r.Key, prefixes) {
				wantRows = append(wantRows, r)
			}
		}
		fetch, refused := guardedFetch(v.fetch, prefixes)
		p, err := New(Options{Prefix: "raw/202", Seed: true, SeedFirstPage: true, Structure: StructureAuto, Workers: 8, PageSize: 5},
			Description[Object]{
				Target:    "s3://example-bucket/raw/202",
				Listing:   Listing,
				Groups:    true,
				Unbounded: true,
				GroupID:   func(o *Object) string { return fmt.Sprintf("v%d", o.Size) },
				Detach:    groupSchema.Detach,
				Size:      func(o *Object) int64 { return o.Size },
			}, fetch)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.ResolvePrefixes(context.Background(), prefixes); err != nil {
			t.Fatalf("ResolvePrefixes: %v", err)
		}
		c := &collect{}
		if _, err := order.Run[Range, Object](context.Background(), p, c, &groupSchema, order.Options{Workers: 8, Budget: 1 << 20, Groups: true}); err != nil {
			t.Fatalf("groups order.Run: %v (refused: %q)", err, refused())
		}
		if bad := refused(); !slices.Equal(bad, []string{"raw/202"}) {
			t.Fatalf("groups refused requests = %q, want exactly [raw/202]", bad)
		}
		if !slices.Equal(c.rows, wantRows) {
			t.Fatalf("groups listed %d rows, want %d", len(c.rows), len(wantRows))
		}
	})
}

// TestRefusalMidListingStillFails verifies that an access_denied returned
// after the probe succeeded fails as today and never switches to separate
// prefixes.
func TestRefusalMidListingStillFails(t *testing.T) {
	var keys []string
	for i := range 30 {
		keys = append(keys, fmt.Sprintf("raw/2025/k-%03d", i))
		keys = append(keys, fmt.Sprintf("raw/2026/k-%03d", i))
	}
	slices.Sort(keys)
	prefixes := []string{"raw/2025/", "raw/2026/"}
	api := newSorted(keys, false, 1)
	api.PageCap = 5
	inner := fetchFrom(api)
	var calls atomic.Int32
	var sawFallback atomic.Bool
	fetch := func(ctx context.Context, q *Query) (*Page[Object], error) {
		if q.Prefix != "raw/202" {
			sawFallback.Store(true)
		}
		// Call 1: probe succeeds. Call 2: page 1 succeeds. Call 3: denied.
		if calls.Add(1) >= 3 {
			return nil, &objhttp.Failure{Class: objhttp.ClassAccessDenied, Status: 403, Cause: errors.New("denied mid-listing")}
		}
		return inner(ctx, q)
	}
	p, err := New(Options{Prefix: "raw/202", Workers: 4, PageSize: 5},
		Description[Object]{Target: "s3://example-bucket/raw/202", Listing: Listing}, fetch)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ResolvePrefixes(context.Background(), prefixes); err != nil {
		t.Fatalf("ResolvePrefixes: %v", err)
	}
	c := &collect{}
	_, err = order.Run[Range, Object](context.Background(), p, c, &Schema, order.Options{Workers: 4, Budget: 1 << 20})
	if err == nil {
		t.Fatal("succeeded despite mid-listing access_denied")
	}
	if f := objhttp.Normalize(err); f == nil || f.Class != objhttp.ClassAccessDenied {
		t.Fatalf("error %v, want access_denied", err)
	}
	if sawFallback.Load() {
		t.Fatal("sent fallback prefix after probe succeeded")
	}
	if listed := p.ListedPrefixes(); listed != nil {
		t.Fatalf("ListedPrefixes() = %q, want nil", listed)
	}
}

// TestBadCredentialsFailsPromptly verifies that when credentials are bad and
// every request is refused with access_denied, a run with 1,000 prefixes fails
// promptly through normal cancellation without trying thousands of prefixes.
func TestBadCredentialsFailsPromptly(t *testing.T) {
	prefixes := make([]string, 1000)
	for i := range prefixes {
		prefixes[i] = fmt.Sprintf("p%04d/", i)
	}
	const workers = 8
	var calls atomic.Int64
	fetch := func(ctx context.Context, q *Query) (*Page[Object], error) {
		calls.Add(1)
		return nil, &objhttp.Failure{Class: objhttp.ClassAccessDenied, Status: 403, Cause: errors.New("bad credentials")}
	}
	p, err := New(Options{Seed: true, SeedFirstPage: true, Workers: workers, PageSize: 100},
		Description[Object]{Target: "s3://example-bucket", Listing: Listing, Unbounded: true}, fetch)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ResolvePrefixes(context.Background(), prefixes); err != nil {
		t.Fatalf("ResolvePrefixes: %v", err)
	}
	c := &collect{}
	_, err = order.Run[Range, Object](context.Background(), p, c, &Schema, order.Options{Workers: workers, Budget: 1 << 20})
	if err == nil {
		t.Fatal("succeeded with bad credentials")
	}
	if f := objhttp.Normalize(err); f == nil || f.Class != objhttp.ClassAccessDenied {
		t.Fatalf("error %v, want access_denied", err)
	}
	if !strings.Contains(err.Error(), "(prefix ") {
		t.Fatalf("error %q does not name the refused prefix", err.Error())
	}
	// Normal cancellation stops the workers after at most about one request
	// per worker (plus the initial probe), never hundreds or thousands.
	if n := calls.Load(); n > 1+workers*4 {
		t.Fatalf("bad credentials sent %d requests across %d workers, want <= %d", n, workers, 1+workers*4)
	}
}

// TestMultiPrefixEmptyAndExactKey checks an empty prefix among several, a
// prefix that is also an exact key (both with children and standalone), and
// adjacent prefixes where prefixCeil(P0) == P1 ("a/" and "a0").
func TestMultiPrefixEmptyAndExactKey(t *testing.T) {
	keys := []string{
		"a/",
		"a/1",
		"a/2",
		"a0",
		"a0/child",
		"b/gap",
		"exact-only",
		"other/x",
	}
	prefixes := []string{"a/", "a0", "empty/", "exact-only"}
	want := []string{"a/", "a/1", "a/2", "a0", "a0/child", "exact-only"}

	for _, incl := range []bool{false, true} {
		t.Run(fmt.Sprintf("inclusive=%v", incl), func(t *testing.T) {
			var inner Fetch[Object]
			if incl {
				inner = (&inclusive{keys: keys, bounded: true, pageCap: 2}).fetch
			} else {
				api := newSorted(keys, false, 1)
				api.PageCap = 2
				inner = fetchFrom(api)
			}
			fetch, refused := guardedFetch(inner, prefixes)
			p, err := New(Options{Workers: 4, PageSize: 2},
				Description[Object]{Target: "test", Listing: Listing, StartInclusive: incl, Unbounded: !incl}, fetch)
			if err != nil {
				t.Fatal(err)
			}
			if err := p.ResolvePrefixes(context.Background(), prefixes); err != nil {
				t.Fatalf("ResolvePrefixes: %v", err)
			}
			c := &collect{}
			if _, err := order.Run[Range, Object](context.Background(), p, c, &Schema, order.Options{Workers: 4, Budget: 1 << 20}); err != nil {
				t.Fatalf("order.Run: %v", err)
			}
			if bad := refused(); !slices.Equal(bad, []string{""}) {
				t.Fatalf("refused requests = %q, want exactly [\"\"]", bad)
			}
			if got := keysOf(c.rows); !slices.Equal(got, want) {
				t.Fatalf("got %q, want %q", got, want)
			}
		})
	}
}

// TestMultiPrefixOneRefusedFailsAndNamesIt: if one of several fallback
// prefixes is denied (403 AccessDenied), the run fails and the error names
// that prefix; it never reports a complete listing with a folder missing.
func TestMultiPrefixOneRefusedFailsAndNamesIt(t *testing.T) {
	keys := []string{
		"raw/2025/a", "raw/2025/b",
		"raw/2026/a", "raw/2026/b",
		"raw/2027/a", "raw/2027/b",
	}
	prefixes := []string{"raw/2025/", "raw/2026/", "raw/2027/"}
	allowed := []string{"raw/2025/", "raw/2027/"} // raw/2026/ is refused

	api := newSorted(keys, false, 1)
	fetch, _ := guardedFetch(fetchFrom(api), allowed)
	p, err := New(Options{Prefix: "raw/202", Seed: true, SeedFirstPage: true, Workers: 4, PageSize: 10},
		Description[Object]{Target: "s3://example-bucket/raw/202", Listing: Listing, Unbounded: true}, fetch)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ResolvePrefixes(context.Background(), prefixes); err != nil {
		t.Fatalf("ResolvePrefixes: %v", err)
	}
	c := &collect{}
	_, err = order.Run[Range, Object](context.Background(), p, c, &Schema, order.Options{Workers: 4, Budget: 1 << 20})
	if err == nil {
		t.Fatalf("succeeded with %d rows despite raw/2026/ being refused", len(c.rows))
	}
	if f := objhttp.Normalize(err); f == nil || f.Class != objhttp.ClassAccessDenied {
		t.Fatalf("error %v: want access_denied", err)
	}
	if !strings.Contains(err.Error(), "raw/2026/") {
		t.Fatalf("error %q does not name the refused prefix raw/2026/", err.Error())
	}
}

// TestMultiPrefixResumeAtEveryBoundary tests resuming at every boundary
// (middle of prefix, exact last key of prefix, gap between prefixes, exact
// key equal to prefix, across an empty prefix, past all prefixes) and with
// within-prefix reused certificates, verifying pairwise disjointness of ALL
// logical intervals (live ranges and reused certificates together) and exact
// combined output.
func TestMultiPrefixResumeAtEveryBoundary(t *testing.T) {
	keys := []string{
		"a/",
		"a/01", "a/02", "a/03", "a/04", "a/05",
		"a0",
		"a0/01", "a0/02", "a0/03",
		"gap/ignored",
		"raw/2025/",
		"raw/2025/01", "raw/2025/02", "raw/2025/03", "raw/2025/04",
		"raw/20255/gap",
		"raw/2027/01", "raw/2027/02", "raw/2027/03",
	}
	prefixes := []string{"a/", "a0", "raw/2025/", "raw/2026/", "raw/2027/"} // raw/2026/ is empty
	full := filterByPrefixes(keys, prefixes)

	boundaries := []struct {
		name  string
		after string
	}{
		{"before first prefix", "!"},
		{"exact key equal to first prefix", "a/"},
		{"middle of first prefix", "a/02"},
		{"exact last key of first prefix", "a/05"},
		{"exact key equal to adjacent second prefix", "a0"},
		{"middle of second prefix", "a0/02"},
		{"in gap between prefixes (older run)", "gap/ignored"},
		{"exact key equal to third prefix", "raw/2025/"},
		{"exact last key before empty prefix", "raw/2025/04"},
		{"in gap before empty prefix", "raw/20255/gap"},
		{"middle of last prefix", "raw/2027/01"},
		{"exact last key of last prefix", "raw/2027/03"},
		{"past all prefixes", "zzz"},
	}

	for _, b := range boundaries {
		var want []string
		for _, k := range full {
			if k > b.after {
				want = append(want, k)
			}
		}
		for _, mode := range []string{"plain", "seed", "prior"} {
			t.Run(b.name+"/"+mode, func(t *testing.T) {
				api := newSorted(keys, false, 1)
				api.PageCap = 2
				fetch, refused := guardedFetch(fetchFrom(api), prefixes)
				opt := Options{
					Seed:          mode == "seed",
					SeedFirstPage: mode == "seed",
					Workers:       8,
					PageSize:      2,
					Resume:        &Resume{After: b.after},
				}
				if mode == "prior" {
					pr := priorOf(keys, 3)
					pr.Stream = &stream{cuts: pr.Cuts, seed: 2}
					opt.Prior = pr
					opt.TilePages = 1
				}
				p, err := New(opt, Description[Object]{Target: "test", Listing: Listing, Unbounded: true}, fetch)
				if err != nil {
					t.Fatal(err)
				}
				if err := p.ResolvePrefixes(context.Background(), prefixes); err != nil {
					t.Fatalf("ResolvePrefixes: %v", err)
				}
				c := &collect{}
				if _, err := order.Run[Range, Object](context.Background(), p, c, &Schema, order.Options{Workers: 4, Budget: 1 << 20}); err != nil {
					t.Fatalf("order.Run: %v", err)
				}
				if bad := refused(); !slices.Equal(bad, []string{""}) {
					t.Fatalf("refused requests on resume = %q, want exactly [\"\"]", bad)
				}
				if got := keysOf(c.rows); !slices.Equal(got, want) {
					t.Fatalf("after %q: got %q, want %q", b.after, got, want)
				}
			})
		}
	}

	// Resume with within-prefix reused certificates: check every emitted live
	// interval and reused certificate together for pairwise non-overlap and
	// exact combined output.
	spanCases := []struct {
		name  string
		after string
		spans []source.Span
	}{
		{
			name:  "within multiple prefixes",
			after: "a/01",
			spans: []source.Span{
				{Lo: "a/02", Hi: "a/04"},
				{Lo: "raw/2025/01", Hi: "raw/2025/03"},
			},
		},
		{
			name:  "touching certificates inside one prefix and K inside first",
			after: "a/02",
			spans: []source.Span{
				{Lo: "a/01", Hi: "a/03"},
				{Lo: "a/03", Hi: "a/05"},
				{Lo: "raw/2027/01", Hi: "raw/2027/02"},
			},
		},
		{
			name:  "certificate starting at exact key of adjacent prefix",
			after: "",
			spans: []source.Span{
				{Lo: "a0", Hi: "a0/02"},
				{Lo: "raw/2027/01", Hi: "raw/2027/03"},
			},
		},
	}
	for _, sc := range spanCases {
		t.Run("reuse/"+sc.name, func(t *testing.T) {
			api := newSorted(keys, false, 1)
			api.PageCap = 2
			fetch, refused := guardedFetch(fetchFrom(api), prefixes)
			opt := Options{Prefixes: prefixes, Workers: 4, PageSize: 2, SplitCoin: func() bool { return true }}
			if sc.after != "" {
				opt.Resume = &Resume{After: sc.after}
			}
			p, err := New(opt, Description[Object]{Target: "test", Listing: Listing}, fetch)
			if err != nil {
				t.Fatal(err)
			}
			p.Reuse(sc.spans)
			var listed, combined []string
			var replays []Range
			var intervals []span
			driveMulti(t, p, p.Root(), sc.spans, full, &listed, &combined, &replays, &intervals)
			if bad := refused(); len(bad) != 0 {
				t.Fatalf("direct multi-prefix sent disallowed requests: %q", bad)
			}
			wantCerts := make([]int, len(sc.spans))
			for i := range wantCerts {
				wantCerts[i] = i
			}
			gotCerts := make([]int, len(replays))
			for i, r := range replays {
				gotCerts[i] = r.cert
			}
			if !slices.Equal(gotCerts, wantCerts) {
				t.Fatalf("replayed cert order = %v, want %v", gotCerts, wantCerts)
			}
			assertIntervalsDisjoint(t, intervals)
			inSpan := func(k string) bool {
				for _, s := range sc.spans {
					if k > s.Lo && (s.HiOpen || k <= s.Hi) {
						return true
					}
				}
				return false
			}
			var want, wantAll []string
			for _, k := range full {
				if k > sc.after {
					wantAll = append(wantAll, k)
					if !inSpan(k) {
						want = append(want, k)
					}
				}
			}
			if !slices.Equal(listed, want) {
				t.Fatalf("listed outside spans: %q, want %q", listed, want)
			}
			if !slices.Equal(combined, wantAll) {
				t.Fatalf("combined live+replayed order:\n got  %q\n want %q", combined, wantAll)
			}
		})
	}
}

// assertIntervalsDisjoint sorts all recorded (lo, hi] intervals (live ranges
// and reused certificates together) and fails if any two overlap.
func assertIntervalsDisjoint(t *testing.T, intervals []span) {
	t.Helper()
	sorted := slices.Clone(intervals)
	slices.SortFunc(sorted, func(a, b span) int {
		if c := strings.Compare(a.lo, b.lo); c != 0 {
			return c
		}
		if a.open != b.open {
			if a.open {
				return 1
			}
			return -1
		}
		return strings.Compare(a.hi, b.hi)
	})
	for i := 1; i < len(sorted); i++ {
		prev, cur := sorted[i-1], sorted[i]
		if prev.open || cur.lo < prev.hi {
			t.Fatalf("overlapping certificate/range intervals: (%q, %q] (open=%v) and (%q, %q] (open=%v)",
				prev.lo, prev.hi, prev.open, cur.lo, cur.hi, cur.open)
		}
	}
}

// driveMulti expands a multi-prefix tree, records every emitted live interval,
// reused certificate span, and combined live+replayed key stream in emission
// order, and checks durable-spill fence invariants: every fenced range stays
// strictly inside its own prefix and never declares ⊥ or ⊤.
func driveMulti(t *testing.T, p *Engine[Object], r Range, reuse []source.Span, full []string, rows, combined *[]string, replays *[]Range, intervals *[]span) {
	t.Helper()
	e := &fenceEmitter{}
	if err := p.Expand(context.Background(), r, e); err != nil {
		t.Fatal(err)
	}
	if r.kind == interval && e.spans > 0 {
		pref := p.roots[r.root]
		if e.spanLo == "" || !strings.HasPrefix(e.spanLo, pref) {
			t.Fatalf("root %d (%q) declared spanLo %q outside prefix", r.root, pref, e.spanLo)
		}
		if k := p.resumeKey(); k != "" && e.spanLo < k {
			t.Fatalf("root %d (%q) declared spanLo %q below resume key %q", r.root, pref, e.spanLo, k)
		}
		if e.spanLo != p.resumeKey() && !p.safe(e.spanLo) {
			t.Fatalf("root %d (%q) declared unsafe spanLo %q", r.root, pref, e.spanLo)
		}
		var lastFence string
		var hasFence bool
		for _, ev := range e.events {
			if ev.kind == 'f' {
				if ev.top {
					t.Fatalf("multi-prefix root %d (%q) declared fence ⊤", r.root, pref)
				}
				if !strings.HasPrefix(ev.key, pref) {
					t.Fatalf("root %d (%q) declared fence %q outside prefix", r.root, pref, ev.key)
				}
				lastFence, hasFence = ev.key, true
			}
			if ev.kind == 'r' && ev.key <= e.spanLo {
				t.Fatalf("root %d emitted row %q at or below spanLo %q", r.root, ev.key, e.spanLo)
			}
		}
		if hasFence && lastFence > e.spanLo {
			*intervals = append(*intervals, span{lo: e.spanLo, hi: lastFence})
		}
	}
	after := p.resumeKey()
	for _, ev := range e.events {
		switch ev.kind {
		case 'r':
			*rows = append(*rows, ev.key)
			*combined = append(*combined, ev.key)
		case 'c':
			if ev.child.kind == reused {
				*replays = append(*replays, ev.child)
				s := reuse[ev.child.cert]
				*intervals = append(*intervals, span{lo: s.Lo, hi: s.Hi, open: s.HiOpen})
				lo := max(s.Lo, after)
				for _, k := range full {
					if k > lo && (s.HiOpen || k <= s.Hi) {
						*combined = append(*combined, k)
					}
				}
				continue
			}
			driveMulti(t, p, ev.child, reuse, full, rows, combined, replays, intervals)
		}
	}
}

// TestOpenRangeBelowTouchingPrefix: the ceiling of a/ is a0, so an open
// range of a/ must not declare that it covers the key a0, which the range of
// the prefix a0 lists.
func TestOpenRangeBelowTouchingPrefix(t *testing.T) {
	for _, tc := range []struct {
		prefixes []string
		spans    int
	}{{[]string{"a/", "a0"}, 0}, {[]string{"a/", "a1"}, 1}} {
		fetch := func(context.Context, *Query) (*Page[Object], error) {
			return &Page[Object]{Rows: []Row{{Key: "a/n"}}}, nil
		}
		p, err := New(Options{Prefix: "a", Prefixes: tc.prefixes, Workers: 2, PageSize: 10},
			Description[Object]{Target: "gcs://example-bucket/a", Listing: Listing}, fetch)
		if err != nil {
			t.Fatal(err)
		}
		e := &fenceEmitter{}
		if err := p.Expand(context.Background(), Range{kind: interval, root: 0, lo: "a/m", open: true}, e); err != nil {
			t.Fatal(err)
		}
		if e.spans != tc.spans {
			t.Errorf("prefixes %q: %d declared spans, want %d", tc.prefixes, e.spans, tc.spans)
		}
	}
}

// TestPrefixMismatchRejected verifies that the shared engine rejects a
// malformed response whose returned key or common prefix does not carry the
// request's prefix, before using it for output, witnesses, or seed descent.
func TestPrefixMismatchRejected(t *testing.T) {
	t.Run("data page key outside request prefix", func(t *testing.T) {
		fetch := func(ctx context.Context, q *Query) (*Page[Object], error) {
			return &Page[Object]{
				Rows: []Row{{Key: "raw/b/escape"}},
			}, nil
		}
		p, err := New(Options{Prefix: "raw/a/", Workers: 2, PageSize: 10},
			Description[Object]{Target: "gcs://example-bucket/raw/a/", Listing: Listing}, fetch)
		if err != nil {
			t.Fatal(err)
		}
		_, err = order.Run[Range, Object](context.Background(), p, &collect{}, &Schema, order.Options{Workers: 2, Budget: 1 << 20})
		if !errors.Is(err, source.ErrProtocol) {
			t.Fatalf("error = %v, want source.ErrProtocol", err)
		}
	})

	t.Run("seed delimiter prefix outside request prefix", func(t *testing.T) {
		var sawEscape atomic.Bool
		fetch := func(ctx context.Context, q *Query) (*Page[Object], error) {
			if q.Prefix == "raw/b/" {
				sawEscape.Store(true)
			}
			if q.Delimiter != "" {
				return &Page[Object]{
					Prefixes: []string{"raw/b/"},
				}, nil
			}
			return &Page[Object]{
				Rows:      []Row{{Key: "raw/a/1"}},
				Truncated: true,
			}, nil
		}
		p, err := New(Options{Prefix: "raw/a/", Seed: true, Workers: 4, PageSize: 10},
			Description[Object]{Target: "gcs://example-bucket/raw/a/", Listing: Listing}, fetch)
		if err != nil {
			t.Fatal(err)
		}
		_, err = order.Run[Range, Object](context.Background(), p, &collect{}, &Schema, order.Options{Workers: 4, Budget: 1 << 20})
		if !errors.Is(err, source.ErrProtocol) {
			t.Fatalf("error = %v, want source.ErrProtocol", err)
		}
		if sawEscape.Load() {
			t.Fatal("engine followed malformed common prefix raw/b/ outside request prefix raw/a/")
		}
	})
}

// TestMultiPrefixSequentialKeepsSinglePrefix confirms sequential mode sends no
// probe, does not engage multi-prefix listing, and reports sequential=true.
func TestMultiPrefixSequentialKeepsSinglePrefix(t *testing.T) {
	keys := []string{"raw/2024/x", "raw/2025/a", "raw/2026/b"}
	api := newSorted(keys, false, 1)
	fetch, queries := recordFetch(fetchFrom(api))
	p, err := New(Options{Prefix: "raw/202", Sequential: true},
		Description[Object]{Target: "test", Listing: Listing}, fetch)
	if err != nil {
		t.Fatal(err)
	}
	if err := p.ResolvePrefixes(context.Background(), []string{"raw/2025/", "raw/2026/"}); err != nil {
		t.Fatalf("ResolvePrefixes: %v", err)
	}
	if qs := queries(); len(qs) != 0 {
		t.Fatalf("sequential ResolvePrefixes sent %d probe requests, want 0", len(qs))
	}
	if listed := p.ListedPrefixes(); listed != nil {
		t.Fatalf("ListedPrefixes() = %q, want nil", listed)
	}
	c := &collect{}
	if _, err := order.Run[Range, Object](context.Background(), p, c, &Schema, order.Options{Workers: 1, Budget: 1 << 20}); err != nil {
		t.Fatal(err)
	}
	if got := keysOf(c.rows); !slices.Equal(got, keys) {
		t.Fatalf("sequential got %q, want %q", got, keys)
	}
	if p.Stats().Counters.On("narrowed_prefixes") {
		t.Fatal("narrowed_prefixes feature should be off in sequential mode")
	}
}

// TestMultiPrefixValidation rejects invalid Prefixes slices at New and
// ResolvePrefixes.
func TestMultiPrefixValidation(t *testing.T) {
	for _, tc := range []struct {
		name     string
		scope    string
		prefixes []string
	}{
		{"empty element", "", []string{"", "a/"}},
		{"equal to scope", "raw/", []string{"raw/"}},
		{"outside scope", "raw/", []string{"other/a/", "raw/b/"}},
		{"unsorted", "", []string{"b/", "a/"}},
		{"duplicate", "", []string{"a/", "a/"}},
		{"nested", "", []string{"a/", "a/b/"}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			if _, err := New(Options{Prefix: tc.scope, Prefixes: tc.prefixes}, Description[Object]{Target: "test", Listing: Listing}, nil); err == nil {
				t.Fatalf("New accepted invalid prefixes %q under scope %q", tc.prefixes, tc.scope)
			}
			p, err := New(Options{Prefix: tc.scope}, Description[Object]{Target: "test", Listing: Listing}, nil)
			if err != nil {
				t.Fatal(err)
			}
			if err := p.ResolvePrefixes(context.Background(), tc.prefixes); err == nil {
				t.Fatalf("ResolvePrefixes accepted invalid prefixes %q under scope %q", tc.prefixes, tc.scope)
			}
		})
	}
}
