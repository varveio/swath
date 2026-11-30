// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package keyrange

import (
	"context"
	"errors"
	"fmt"
	"math/rand"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange/keyrangetest"
)

// runEnd runs a parallel listing with the end check on (unbounded) or off,
// and returns the error instead of failing.
func runEnd(t *testing.T, api lister, opt Options, workers int, unbounded bool) ([]string, Stats, error) {
	t.Helper()
	opt.Workers = workers
	p, err := New(opt, Description[Object]{Target: "test", Listing: Listing, Size: func(o *Object) int64 { return o.Size },
		Unbounded: unbounded}, fetchFrom(api))
	if err != nil {
		t.Fatal(err)
	}
	c := &collect{}
	_, err = order.Run[Range, Object](context.Background(), p, c, &Schema, order.Options{Workers: workers, Budget: 500 * 256})
	return keysOf(c.rows), p.Stats(), err
}

// naraShape is the shape that lost keys on MinIO: two folders whose names
// extend the third's with '-' sort before it ('-' < '/'), each holding more
// keys than a page.
func naraShape(n int) []string {
	var keys []string
	for i := range n {
		keys = append(keys, fmt.Sprintf("census-descriptions/%05d", i), fmt.Sprintf("census-maps/%05d.jpg", i))
		keys = append(keys, fmt.Sprintf("census/%03d-State/%05d.jpg", i%7, i))
	}
	return keys
}

// The omitting fake loses the folder's keys without an error when the check
// is off (it models the fault), and the check turns that into ErrOmitted.
func TestEndCheckCatchesOmission(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	keys := naraShape(1500)
	for _, w := range []int{4, 16, 64} {
		for _, pageSize := range []int{100, 1000} {
			what := fmt.Sprintf("workers %d page %d", w, pageSize)
			omits := func() *sorted { f := newSorted(keys, false, 1); f.Omits = true; return f }
			opt := Options{Seed: true, SeedFirstPage: true, PageSize: pageSize}
			got, _, err := runEnd(t, omits(), opt, w, false)
			if err != nil || len(got) >= len(keys) {
				t.Fatalf("%s, check off: %d of %d keys, err %v: the fake does not omit keys", what, len(got), len(keys), err)
			}
			_, st, err := runEnd(t, omits(), opt, w, true)
			if !errors.Is(err, source.ErrOmitted) {
				t.Fatalf("%s, check on: err %v, want ErrOmitted (claims %d, contradicted %d)", what, err,
					st.Get(cEndClaims), st.Get(cEndContradicted))
			}
			if errors.Is(err, source.ErrProtocol) {
				t.Fatalf("%s: an omission is not a protocol violation (the journal must stay resumable)", what)
			}
			if st.Get(cEndOmitted) == 0 || st.Get(cEndAskedAgain) < endTries || st.Get(cEndWitnessChecks) <= endTries {
				t.Fatalf("%s: omitted %d, asked again %d, witness checks %d", what, st.Get(cEndOmitted), st.Get(cEndAskedAgain), st.Get(cEndWitnessChecks))
			}
		}
	}
}

// Keys written just before the run (within the clocks' minute) are no
// witness that keeps a chain going, but a store that still ends the
// listing below one when asked again omits it: live on MinIO, a run within
// a minute of the writes exited 0 with 13,600 of 16,000 keys, every key
// too young to count. Here the folders the seed lists are the witnesses;
// TestEndCheckYoungKeyOnly has a young key alone.
func TestEndCheckYoungKeysOmitted(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	keys := naraShape(1500)
	young := func(*Object) int64 { return time.Now().UnixMicro() }
	for _, w := range []int{4, 16, 64} {
		f := newSorted(keys, false, 1)
		f.Omits = true
		p, err := New(Options{Workers: w, Seed: true, SeedFirstPage: true, PageSize: 1000},
			Description[Object]{Target: "test", Listing: Listing, Unbounded: true, Modified: young}, fetchFrom(f))
		if err != nil {
			t.Fatal(err)
		}
		c := &collect{}
		_, err = order.Run[Range, Object](context.Background(), p, c, &Schema, order.Options{Workers: w, Budget: 500 * 256})
		if st := p.Stats(); !errors.Is(err, source.ErrOmitted) || st.Get(cEndYoung) == 0 {
			t.Fatalf("workers %d: %d of %d keys, err %v, young %d: want ErrOmitted", w, len(c.rows), len(keys), err, st.Get(cEndYoung))
		}
	}
}

// TestEndCheckYoungKeyOnly: the only key after the claim, b/1, is young,
// and no folder was listed: the ladder finds nothing from before the run
// and confirms the claim, but the run has seen b/1 past it, and a store
// that keeps ending the listing after a/1 below it omits it: the run stops
// with omitted_keys, nothing emitted.
func TestEndCheckYoungKeyOnly(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	api := &aged{newSorted([]string{"a/1", "b/1"}, false, 1), map[string]bool{"b/1": true}}
	inner := fetchFrom(api)
	omits := func(ctx context.Context, q *Query) (*Page[Object], error) {
		if q.Prefix == "" && q.After == "a/1" && q.Token == "" {
			return &Page[Object]{}, nil
		}
		return inner(ctx, q)
	}
	p, err := New(Options{Workers: 1}, Description[Object]{Target: "test", Listing: Listing, Unbounded: true,
		Modified: func(o *Object) int64 { return o.Size }}, omits)
	if err != nil {
		t.Fatal(err)
	}
	b := &batches{}
	err = p.expandRange(t.Context(), Range{lo: "a/1", open: true, id: 1, born: fromSeed}, b)
	if st := p.Stats(); !errors.Is(err, source.ErrOmitted) || st.Get(cEndYoung) == 0 || st.Get(cEndLadders) != 1 || len(b.keys) != 0 {
		t.Fatalf("err %v, listed %q, young witnesses %d, ladders %d: want omitted_keys after the ladder, nothing listed",
			err, b.keys, st.Get(cEndYoung), st.Get(cEndLadders))
	}
}

// TestEndCheckYoungKeyAfterGoneWitness: the witness past the claim was
// listed and has been deleted since; the only key after the claim is c/1,
// young, which the ladder lists. With the witness gone the claim is as
// TestEndCheckYoungKeyOnly's: a store that keeps ending the listing after
// a/1 below c/1 omits it, and the run stops with omitted_keys once it has
// been asked again three times, nothing emitted. The witness is a key, a
// folder, or a key above c/1 and so the greatest key the run listed, which
// cannot stand for the young key: the ladder's own young key does.
func TestEndCheckYoungKeyAfterGoneWitness(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	for _, gone := range []string{"b/0", "b/", "z/0"} {
		api := &aged{newSorted([]string{"a/1", "c/1"}, false, 1), map[string]bool{"c/1": true}}
		inner := fetchFrom(api)
		omits := func(ctx context.Context, q *Query) (*Page[Object], error) {
			if q.Prefix == "" && q.After == "a/1" && q.Token == "" {
				return &Page[Object]{}, nil
			}
			return inner(ctx, q)
		}
		p, err := New(Options{Workers: 1}, Description[Object]{Target: "test", Listing: Listing, Unbounded: true,
			Modified: func(o *Object) int64 { return o.Size }}, omits)
		if err != nil {
			t.Fatal(err)
		}
		if strings.HasSuffix(gone, "/") {
			p.witness(&Page[Object]{Prefixes: []string{gone}})
		} else {
			p.witness(&Page[Object]{Rows: []Row{{Key: gone, Data: Object{Size: 1}}}})
		}
		b := &batches{}
		err = p.expandRange(t.Context(), Range{lo: "a/1", open: true, id: 1, born: fromSeed}, b)
		if st := p.Stats(); !errors.Is(err, source.ErrOmitted) || st.Get(cEndRacedGone) != 1 || st.Get(cEndYoung) != endTries ||
			st.Get(cEndAskedAgain) != endTries || len(b.keys) != 0 {
			t.Errorf("witness %q gone: err %v, listed %q, gone %d, young witnesses %d, asked again %d: want omitted_keys after "+
				"%d requests asked again, nothing listed", gone, err, b.keys, st.Get(cEndRacedGone), st.Get(cEndYoung), st.Get(cEndAskedAgain), endTries)
		}
	}
}

// errRequestCap ends a check that keeps asking.
var errRequestCap = errors.New("more requests than the check needs")

// TestEndCheckWitnessGoneAfterLastAsk: the witness b/0 stands while the
// claim after a/1 is asked again three times, the store ending the listing
// below it each time, and is deleted before it is asked about again; the
// ladder then finds c/0, from before the run, or only c/1, young, and the
// store keeps ending the listing below it. c/0 existed through the three
// answers, so they omitted it: the run stops with no request asked again.
// c/1 may have been written after them: it is asked about three times
// first. Either way the check ends, within a bound of requests.
func TestEndCheckWitnessGoneAfterLastAsk(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	for _, c := range []struct {
		next  string
		asked int64
	}{{"c/0", endTries}, {"c/1", 2 * endTries}} {
		api := &aged{newSorted([]string{"a/1", "b/0", c.next}, false, 1), map[string]bool{"c/1": true}}
		inner := fetchFrom(api)
		var mu sync.Mutex
		claims, requests := 0, 0
		fetch := func(ctx context.Context, q *Query) (*Page[Object], error) {
			claim := q.Prefix == "" && q.After == "a/1" && q.Token == ""
			mu.Lock()
			requests++
			if claim {
				claims++
			}
			over, deleted := requests > 100, claims > endTries // the chain's own page and three asked again
			mu.Unlock()
			if over {
				return nil, errRequestCap
			}
			if claim {
				return &Page[Object]{}, nil
			}
			pg, err := inner(ctx, q)
			if err == nil && deleted {
				pg.Rows = slices.DeleteFunc(pg.Rows, func(r Row) bool { return r.Key == "b/0" })
			}
			return pg, err
		}
		p, err := New(Options{Workers: 1}, Description[Object]{Target: "test", Listing: Listing, Unbounded: true,
			Modified: func(o *Object) int64 { return o.Size }}, fetch)
		if err != nil {
			t.Fatal(err)
		}
		p.witness(&Page[Object]{Rows: []Row{{Key: "b/0", Data: Object{Size: 1}}}})
		err = p.expandRange(t.Context(), Range{lo: "a/1", open: true, id: 1, born: fromSeed}, &batches{})
		if st := p.Stats(); !errors.Is(err, source.ErrOmitted) || !strings.Contains(err.Error(), c.next) ||
			st.Get(cEndRacedGone) != 1 || st.Get(cEndAskedAgain) != c.asked {
			t.Errorf("then %s: err %v after %d requests, gone %d, asked again %d: want omitted_keys naming it after %d asked again",
				c.next, err, requests, st.Get(cEndRacedGone), st.Get(cEndAskedAgain), c.asked)
		}
	}
}

// TestEndCheckYoungWitnessReplacedNotOmitted: every answer is the store's
// true one. The witness b/0 is gone; the ladder lists c/1, written since the
// chain's page; c/1 is deleted as the claim is asked again, which rightly
// lists nothing, and another chain then lists d/1, written after that. c/1
// gone, d/1 stands against the claim: the claim was never asked again
// since d/1 was written, so nothing is omitted; asked again, the answer
// lists d/1 and the claim stands.
func TestEndCheckYoungWitnessReplacedNotOmitted(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	young := time.Now().UnixMicro()
	api := &aged{newSorted([]string{"a/1", "c/1", "d/1"}, false, 1), map[string]bool{"c/1": true, "d/1": true}}
	inner := fetchFrom(api)
	var p *Engine[Object]
	var mu sync.Mutex
	present := map[string]bool{"a/1": true}
	claims := 0
	fetch := func(ctx context.Context, q *Query) (*Page[Object], error) {
		mu.Lock()
		n := -1
		if q.Prefix == "" && q.After == "a/1" && q.Token == "" {
			n = claims
			claims++
		}
		if n == 1 {
			delete(present, "c/1") // deleted before the claim is asked again
		}
		mu.Unlock()
		pg, err := inner(ctx, q)
		if err != nil {
			return nil, err
		}
		mu.Lock()
		pg.Rows = slices.DeleteFunc(pg.Rows, func(r Row) bool { return !present[r.Key] })
		switch n {
		case 0:
			present["c/1"] = true // written after the chain's page
		case 1:
			present["d/1"] = true // written after the claim was asked again
		}
		mu.Unlock()
		if n == 1 {
			p.witness(&Page[Object]{Rows: []Row{{Key: "d/1", Data: Object{Size: young}}}}) // another chain lists it
		}
		return pg, nil
	}
	var err error
	if p, err = New(Options{Workers: 1}, Description[Object]{Target: "test", Listing: Listing, Unbounded: true,
		Modified: func(o *Object) int64 { return o.Size }}, fetch); err != nil {
		t.Fatal(err)
	}
	p.witness(&Page[Object]{Rows: []Row{{Key: "b/0", Data: Object{Size: 1}}}})
	err = p.expandRange(t.Context(), Range{lo: "a/1", open: true, id: 1, born: fromSeed}, &batches{})
	if st := p.Stats(); err != nil || st.Get(cEndRacedGone) != 2 || st.Get(cEndYoungSettled) != 1 || st.Get(cEndOmitted) != 0 {
		t.Fatalf("err %v, gone %d, young settled %d, omitted %d: want the claim to stand once asked again against d/1",
			err, st.Get(cEndRacedGone), st.Get(cEndYoungSettled), st.Get(cEndOmitted))
	}
}

// TestEndCheckWitnessesKeepGoing: each witness is deleted as it is asked
// about, and another stands against the claim: keys from before the run
// (b/1, b/2, ...), which the ladder finds, or young ones (c/1, c/2, ...),
// each written as the last is deleted and listed by another chain. The
// check replaces a witness found gone three times; the fourth time it ends
// the check: keys from before the run follow the claim, so the chain goes
// on after it; young keys are not chased, and the claim stands.
func TestEndCheckWitnessesKeepGoing(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	young := time.Now().UnixMicro()
	for _, c := range []struct {
		folder string
		young  bool
		more   bool
	}{{"b/", false, true}, {"c/", true, false}} {
		keys := []string{"a/1"}
		ages := map[string]bool{}
		present := map[string]bool{"a/1": true}
		for i := 1; i < 10; i++ {
			k := fmt.Sprintf("%s%d", c.folder, i)
			keys = append(keys, k)
			ages[k] = c.young
			present[k] = !c.young || i == 1
		}
		inner := fetchFrom(&aged{newSorted(keys, false, 1), ages})
		var p *Engine[Object]
		var mu sync.Mutex
		fetch := func(ctx context.Context, q *Query) (*Page[Object], error) {
			if q.Prefix == "" && q.After == "a/1" && q.Token == "" {
				return &Page[Object]{}, nil // the store keeps ending the listing after a/1
			}
			if q.After == "" && q.Max == 1 && strings.HasPrefix(q.Prefix, c.folder) {
				// Asked about, the witness is deleted; a young one's
				// successor is written and another chain lists it.
				var i int
				fmt.Sscanf(q.Prefix[len(c.folder):], "%d", &i)
				next := fmt.Sprintf("%s%d", c.folder, i+1)
				mu.Lock()
				delete(present, q.Prefix)
				if c.young {
					present[next] = true
				}
				mu.Unlock()
				if c.young {
					p.witness(&Page[Object]{Rows: []Row{{Key: next, Data: Object{Size: young}}}})
				}
			}
			pg, err := inner(ctx, q)
			if err != nil {
				return nil, err
			}
			mu.Lock()
			pg.Rows = slices.DeleteFunc(pg.Rows, func(r Row) bool { return !present[r.Key] })
			mu.Unlock()
			return pg, nil
		}
		var err error
		if p, err = New(Options{Workers: 1}, Description[Object]{Target: "test", Listing: Listing, Unbounded: true,
			Modified: func(o *Object) int64 { return o.Size }}, fetch); err != nil {
			t.Fatal(err)
		}
		p.witness(&Page[Object]{Rows: []Row{{Key: "b/0", Data: Object{Size: 1}}}})
		more, _, err := checkEndOnce(t.Context(), p, &Query{After: "a/1", Max: 5}, &Page[Object]{}, "a/1")
		if st := p.Stats(); err != nil || more != c.more || st.Get(cEndRacedGone) != endTries+1 || st.Get(cEndGoneAgain) != 1 ||
			st.Get(cEndWitnessChecks) != endTries+1 {
			t.Errorf("%s: err %v, more %v, gone %d, gone again %d, witness checks %d: want more %v after %d witnesses found gone",
				c.folder, err, more, st.Get(cEndRacedGone), st.Get(cEndGoneAgain), st.Get(cEndWitnessChecks), c.more, endTries+1)
		}
	}
}

// On a store that answers correctly the check finds nothing to contradict:
// the same keys, no contradiction and no request asked again, across the
// keyspaces, worker counts, short pages, the seed and structure probes. Its
// only requests are ladders: at most one per claim, each at most one
// request for its claim's folder and two per level above. (A ladder's
// floor covers every later claim above it; how many that saves depends on
// the order the claims end in, measured on AWS in range-engine.md.)
func TestEndCheckHealthyStoresCostLittle(t *testing.T) {
	spaces := keyspaces()
	for name, keys := range hostile() {
		spaces[name] = keys
	}
	spaces["nara"] = naraShape(300)
	for name, keys := range spaces {
		want := slices.Compact(slices.Sorted(slices.Values(keys)))
		for i, w := range []int{1, 4, 64} {
			for _, short := range []bool{false, true} {
				opt := Options{Seed: i != 1, SeedFirstPage: i != 1, PageSize: 7}
				if short {
					opt.Structure = StructureAuto
				}
				got, st, err := runEnd(t, newSorted(keys, short, int64(i)), opt, w, true)
				what := fmt.Sprintf("%s workers %d short %v", name, w, short)
				if err != nil {
					t.Fatalf("%s: %v", what, err)
				}
				if !slices.Equal(got, want) {
					t.Fatalf("%s: %d keys, want %d", what, len(got), len(want))
				}
				if st.Get(cEndContradicted)+st.Get(cEndWitnessChecks)+st.Get(cEndAskedAgain)+st.Get(cEndLadderFound) != 0 {
					t.Fatalf("%s: contradicted %d, witness checks %d, asked again %d, ladder found %d on a correct store", what,
						st.Get(cEndContradicted), st.Get(cEndWitnessChecks), st.Get(cEndAskedAgain), st.Get(cEndLadderFound))
				}
				depth := int64(0)
				for _, k := range want {
					depth = max(depth, int64(strings.Count(k, "/")))
				}
				// How many ladders run depends on the order the claims end in
				// (a claim below the floor needs its own), so the bound is per
				// claim, not per run.
				if l, r := st.Get(cEndLadders), st.Get(cEndLadderRequests); r > l*(2*depth+1) || l > st.Get(cEndClaims) {
					t.Fatalf("%s: %d ladders, %d ladder requests (depth %d) for %d claims", what, l, r, depth, st.Get(cEndClaims))
				}
			}
		}
	}
}

// A provider that bounds its requests (GCS, Azure) checks nothing: its
// final page says only that its range is done.
func TestEndCheckOffForBoundedProviders(t *testing.T) {
	_, st, err := runEnd(t, newSorted(naraShape(300), false, 1), Options{Seed: true, PageSize: 50}, 8, false)
	if err != nil {
		t.Fatal(err)
	}
	if n := st.Get(cEndClaims); n != 0 {
		t.Fatalf("end_check.claims %d without Description.Unbounded", n)
	}
	if st.Counters.On("end_check") {
		t.Fatal("the end_check counters are reported for a provider that does not check")
	}
}

// omitScript is a fake whose answers to start-after requests a test scripts:
// answer(n, in) returns an omitted page for the n-th one (from 0) when
// omit says so, else the store's own answer.
type omitScript struct {
	*sorted
	mu   sync.Mutex
	n    int
	omit func(n int, in *keyrangetest.ListInput) bool
}

func (s *omitScript) List(ctx context.Context, in *keyrangetest.ListInput) (*keyrangetest.Page, error) {
	if in.StartAfter != "" && in.ContinuationToken == "" && in.Delimiter == "" {
		s.mu.Lock()
		n := s.n
		s.n++
		s.mu.Unlock()
		if s.omit(n, in) {
			return &keyrangetest.Page{}, nil
		}
	}
	return s.sorted.List(ctx, in)
}

// checkEndOnce is checkEnd on a chain, with no group state and no resume
// key, that cannot list on past young keys: a claim it leaves unsettled
// stops the run (unconfirmed). more: keys follow l, the claim's last key.
func checkEndOnce(ctx context.Context, p *Engine[Object], in *Query, out *Page[Object], c string) (more bool, l string, err error) {
	v, l, err := p.checkEnd(ctx, in, out, chainEnd[Object]{c: c, g: &groups[Object]{}, emitted: c})
	if v == unsettled {
		return false, l, p.unconfirmed(in, l)
	}
	return v == follow, l, err
}

// checkOne runs checkEnd on one claim: the page out (final) that a chain
// started after after returned, with c the cursor before it, the run
// having seen witness (a key, or a folder when it ends in '/'). more: keys
// follow l, the claim's last key, and the chain goes on after it.
func checkOne(t *testing.T, api lister, witness, after string, out *Page[Object], c string) (more bool, l string, _ Stats, _ error) {
	t.Helper()
	p, err := New(Options{Workers: 1}, Description[Object]{Target: "test", Listing: Listing, Unbounded: true}, fetchFrom(api))
	if err != nil {
		t.Fatal(err)
	}
	if witness != "" {
		seen := &Page[Object]{}
		if witness[len(witness)-1] == '/' {
			seen.Prefixes = []string{witness}
		} else {
			seen.Rows = []Row{{Key: witness}}
		}
		p.witness(seen)
	}
	ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second) // a looping check fails, not hangs
	defer cancel()
	more, l, err = checkEndOnce(ctx, p, &Query{After: after, Max: 5}, out, c)
	return more, l, p.Stats(), err
}

func TestEndCheckDecisions(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	keys := []string{"a/1", "a/2", "a/3", "b/1", "b/2"}
	empty := func() *Page[Object] { return &Page[Object]{} }
	t.Run("no witness and nothing after: a ladder confirms, and is the floor", func(t *testing.T) {
		f := newSorted(keys, false, 1)
		p, err := New(Options{Workers: 1}, Description[Object]{Target: "test", Listing: Listing, Unbounded: true}, fetchFrom(f))
		if err != nil {
			t.Fatal(err)
		}
		for _, l := range []string{"b/2", "b/3", "c"} {
			if more, _, err := checkEndOnce(context.Background(), p, &Query{After: "a/1", Max: 5}, &Page[Object]{Rows: []Row{{Key: l}}}, "a/1"); err != nil || more {
				t.Fatalf("claim after %q: more %v err %v", l, more, err)
			}
		}
		st := p.Stats()
		// b/2: the folder b/ after b/2, the scope after b0, and b0 itself.
		if st.Get(cEndLadders) != 1 || st.Get(cEndLadderRequests) != 3 || f.Calls != 3 || st.Get(cEndFloor) != 2 || st.Get(cEndContradicted) != 0 {
			t.Fatalf("ladders %d requests %d calls %d floor %d contradicted %d", st.Get(cEndLadders), st.Get(cEndLadderRequests), f.Calls,
				st.Get(cEndFloor), st.Get(cEndContradicted))
		}
	})
	t.Run("no witness, keys after: the ladder finds them", func(t *testing.T) {
		f := newSorted(keys, false, 1)
		more, l, st, err := checkOne(t, f, "", "a/1", empty(), "a/1")
		if err != nil || !more || l != "a/1" || st.Get(cEndLadderFound) != 1 || st.Get(cEndRacedNew) != 1 {
			t.Fatalf("err %v more %v after %q found %d raced %d", err, more, l, st.Get(cEndLadderFound), st.Get(cEndRacedNew))
		}
	})
	t.Run("a folder marker equal to the page's end is no witness", func(t *testing.T) {
		f := newSorted([]string{"a/"}, false, 1)
		_, _, st, err := checkOne(t, f, "a/", "", &Page[Object]{Rows: []Row{{Key: "a/"}}}, "")
		if err != nil || st.Get(cEndContradicted) != 0 || st.Get(cEndLadders) != 1 {
			t.Fatalf("err %v contradicted %d ladders %d", err, st.Get(cEndContradicted), st.Get(cEndLadders))
		}
	})
	t.Run("a store that keeps omitting: ErrOmitted", func(t *testing.T) {
		s := &omitScript{sorted: newSorted(keys, false, 1), omit: func(int, *keyrangetest.ListInput) bool { return true }}
		_, _, st, err := checkOne(t, s, "b/", "a/1", empty(), "a/1")
		if !errors.Is(err, source.ErrOmitted) || st.Get(cEndOmitted) != 1 || st.Get(cEndAskedAgain) != endTries {
			t.Fatalf("err %v omitted %d asked again %d", err, st.Get(cEndOmitted), st.Get(cEndAskedAgain))
		}
	})
	t.Run("keys written after the page: the chain goes on after it", func(t *testing.T) {
		// The page was the store's true answer when it was asked; the keys
		// after a/1 came later, and the run saw b/2 meanwhile.
		f := newSorted(keys, false, 1)
		more, l, st, err := checkOne(t, f, "b/2", "a/1", empty(), "a/1")
		if err != nil || !more || l != "a/1" || st.Get(cEndRacedNew) != 1 || st.Get(cEndOmitted) != 0 {
			t.Fatalf("err %v more %v after %q raced %d omitted %d", err, more, l, st.Get(cEndRacedNew), st.Get(cEndOmitted))
		}
	})
	t.Run("a store whose listing lags: the chain goes on", func(t *testing.T) {
		s := &omitScript{sorted: newSorted(keys, false, 1), omit: func(n int, _ *keyrangetest.ListInput) bool { return n < endTries-1 }}
		more, _, st, err := checkOne(t, s, "b/1", "a/3", empty(), "a/3")
		if err != nil || !more || st.Get(cEndRacedNew) != 1 {
			t.Fatalf("err %v more %v raced %d", err, more, st.Get(cEndRacedNew))
		}
	})
	t.Run("a witness deleted since: the ladder decides, and nothing follows", func(t *testing.T) {
		s := &omitScript{sorted: newSorted(keys, false, 1), omit: func(int, *keyrangetest.ListInput) bool { return true }}
		more, _, st, err := checkOne(t, s, "c/1", "b/2", empty(), "b/2")
		if err != nil || more || st.Get(cEndRacedGone) != 1 || st.Get(cEndLadders) != 1 || st.Get(cEndAskedAgain) != 0 {
			t.Fatalf("err %v more %v gone %d ladders %d asked again %d", err, more, st.Get(cEndRacedGone), st.Get(cEndLadders), st.Get(cEndAskedAgain))
		}
	})
	t.Run("a last key the provider refuses as a bound: asked again after its accepted prefix", func(t *testing.T) {
		// The fake refuses control characters in start-after, as S3 does.
		f := newSorted([]string{"a/\x01", "a/\x01x", "b/1"}, false, 1)
		more, l, st, err := checkOne(t, f, "b/1", "a/", &Page[Object]{Rows: []Row{{Key: "a/\x01"}}}, "a/")
		if err != nil || !more || l != "a/\x01" || st.Get(cEndRacedNew) != 1 {
			t.Fatalf("err %v more %v after %q raced %d", err, more, l, st.Get(cEndRacedNew))
		}
	})
	t.Run("pages below a refused last key that repeat their token: a broken listing, not a loop", func(t *testing.T) {
		cyc := &belowCycle{sorted: newSorted([]string{"a/\x01", "a/\x02", "b/1"}, false, 1), bound: "a/"}
		_, _, _, err := checkOne(t, cyc, "b/1", "a/", &Page[Object]{Rows: []Row{{Key: "a/\x05"}}}, "a/")
		if !errors.Is(err, source.ErrProtocol) {
			t.Fatalf("err %v after %d cycling pages, want a protocol violation", err, cyc.n)
		}
	})
	t.Run("a store that answers the start key again: a broken listing, not a loop", func(t *testing.T) {
		echo := &echoAfter{sorted: newSorted(keys, false, 1)}
		_, _, _, err := checkOne(t, echo, "b/2", "a/1", &Page[Object]{Rows: []Row{{Key: "a/2"}}}, "a/1")
		if !errors.Is(err, source.ErrProtocol) || echo.n > 2 {
			t.Fatalf("err %v after %d echoed pages, want a protocol violation at the first", err, echo.n)
		}
	})
	t.Run("a page with keys: the claim is after its last key", func(t *testing.T) {
		s := &omitScript{sorted: newSorted(keys, false, 1), omit: func(int, *keyrangetest.ListInput) bool { return false }}
		more, l, st, err := checkOne(t, s, "b/1", "a/1", &Page[Object]{Rows: []Row{{Key: "a/2"}}}, "a/1")
		if err != nil || !more || l != "a/2" || st.Get(cEndRacedNew) != 1 {
			t.Fatalf("err %v more %v after %q raced %d", err, more, l, st.Get(cEndRacedNew))
		}
	})
}

// belowCycle answers a chain that starts after bound with a truncated page
// of its first key and the same token forever: pages below the last key
// asked after that make no progress.
type belowCycle struct {
	*sorted
	bound string
	n     int
}

func (c *belowCycle) List(ctx context.Context, in *keyrangetest.ListInput) (*keyrangetest.Page, error) {
	if in.Delimiter == "" && (in.ContinuationToken == "T" || in.ContinuationToken == "" && in.StartAfter == c.bound) {
		c.n++
		return &keyrangetest.Page{Contents: []keyrangetest.Object{{Key: c.Keys[0]}}, IsTruncated: true, NextContinuationToken: "T"}, nil
	}
	return c.sorted.List(ctx, in)
}

// shortFinal answers every request that starts after a key with the next
// key alone, as a final page, though keys follow: a service whose listing
// ends early on every page and progresses only when asked again.
type shortFinal struct{ *sorted }

func (s *shortFinal) List(ctx context.Context, in *keyrangetest.ListInput) (*keyrangetest.Page, error) {
	out, err := s.sorted.List(ctx, in)
	if err == nil && in.StartAfter != "" && in.ContinuationToken == "" && in.Delimiter == "" && len(out.Contents) > 1 {
		out = &keyrangetest.Page{Contents: out.Contents[:1]}
	}
	return out, err
}

// batches records the size of each batch of rows a range emits, and its
// fences.
type batches struct {
	sizes  []int
	keys   []string
	rows   []Row
	fences int
}

func (b *batches) Rows(rows []Row) error {
	b.sizes = append(b.sizes, len(rows))
	b.keys = append(b.keys, keysOf(rows)...)
	b.rows = append(b.rows, rows...)
	return nil
}

// rowsOf is every row emitted, in order.
func (b *batches) rowsOf() []Row { return b.rows }

func (b *batches) Child(Range) error         { return errors.New("no split expected") }
func (b *batches) Span(string, string, bool) {}
func (b *batches) Fence(string, bool)        { b.fences++ }

// A service that ends every page early while keys follow, below a witness
// far ahead: the range emits each recovered page as it comes, never a
// buffer of all of them, and lists every key (review of #684: checkEnd
// once concatenated every recovered page before returning).
func TestEndCheckStreamsRecoveredPages(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	var keys []string
	for i := range 200 {
		keys = append(keys, fmt.Sprintf("a/%04d", i))
	}
	keys = append(keys, "z/1")
	api := &shortFinal{newSorted(keys, false, 1)}
	p, err := New(Options{Workers: 1, PageSize: 50, SplitCoin: func() bool { return false }},
		Description[Object]{Target: "test", Listing: Listing, Unbounded: true}, fetchFrom(api))
	if err != nil {
		t.Fatal(err)
	}
	p.witness(&Page[Object]{Prefixes: []string{"z/"}})
	b := &batches{}
	if err := p.expandRange(t.Context(), Range{lo: "a/", open: true, id: 1, born: fromSeed}, b); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(b.keys, keys) {
		t.Fatalf("%d keys listed, want %d", len(b.keys), len(keys))
	}
	if m := slices.Max(b.sizes); m > 1 {
		t.Fatalf("a batch of %d rows: recovered pages were buffered, not emitted one at a time", m)
	}
	if st := p.Stats(); st.Get(cEndRacedNew) < 199 || b.fences < 199 {
		t.Fatalf("raced %d, fences %d", st.Get(cEndRacedNew), b.fences)
	}
}

// A service that answers the range's chain after a key with an empty final
// page every time, while the same request asked again lists keys after it:
// no progress, an omission, not a loop.
func TestEndCheckRestartWithoutProgress(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	keys := []string{"a/1", "a/2", "b/1"}
	n := 0
	// Every other request after a/1 is empty: the range's, then the one
	// asked again lists a/2.
	s := &omitScript{sorted: newSorted(keys, false, 1), omit: func(_ int, in *keyrangetest.ListInput) bool {
		if in.StartAfter != "a/1" {
			return false
		}
		n++
		return n%2 == 1
	}}
	p, err := New(Options{Workers: 1, PageSize: 5}, Description[Object]{Target: "test", Listing: Listing, Unbounded: true}, fetchFrom(s))
	if err != nil {
		t.Fatal(err)
	}
	p.witness(&Page[Object]{Rows: []Row{{Key: "b/1"}}})
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	err = p.expandRange(ctx, Range{lo: "a/1", open: true, id: 1, born: fromSeed}, &batches{})
	if !errors.Is(err, source.ErrOmitted) || errors.Is(err, context.DeadlineExceeded) {
		t.Fatalf("err %v after %d requests after a/1, want ErrOmitted", err, n)
	}
}

// echoAfter answers every start-after request with that key alone, as a
// final page: a service that makes no progress.
type echoAfter struct {
	*sorted
	n int
}

func (e *echoAfter) List(ctx context.Context, in *keyrangetest.ListInput) (*keyrangetest.Page, error) {
	if in.StartAfter != "" && in.ContinuationToken == "" && in.Delimiter == "" {
		e.n++
		return &keyrangetest.Page{Contents: []keyrangetest.Object{{Key: in.StartAfter}}}, nil
	}
	return e.sorted.List(ctx, in)
}

func TestLadder(t *testing.T) {
	q := func(prefix, after string) Query { return Query{Prefix: prefix, After: after, Max: 1} }
	for _, c := range []struct {
		l, scope string
		want     []Query
	}{
		{"k", "", []Query{q("", "k")}},
		{"a/b/k", "", []Query{q("a/b/", "a/b/k"), q("a/", "a/b0"), q("a/b0", ""), q("", "a0"), q("a0", "")}},
		{"a/b/k", "a/", []Query{q("a/b/", "a/b/k"), q("a/", "a/b0"), q("a/b0", "")}},
		{"a/b/k", "a/b/", []Query{q("a/b/", "a/b/k")}},
		// A scope that is not a folder: "a" covers a-x/ and a/.
		{"a/b/k", "a", []Query{q("a/b/", "a/b/k"), q("a/", "a/b0"), q("a/b0", ""), q("a", "a0"), q("a0", "")}},
		{"a/", "", []Query{q("a/", "a/"), q("", "a0"), q("a0", "")}},
	} {
		if got := ladder(c.l, c.scope); !slices.Equal(got, c.want) {
			t.Errorf("ladder(%q, %q) = %+v, want %+v", c.l, c.scope, got, c.want)
		}
	}
}

// Whatever the tiling, an omitting store never ends a run with keys
// missing and no error: random splits with the seed off (neighbours that
// all lie), one worker (the lying tile is the last), several scopes.
func TestEndCheckNeverShortOnOmittingStore(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	keys := naraShape(400)
	for _, scope := range []string{"", "census", "census/"} {
		var want []string
		for _, k := range slices.Sorted(slices.Values(keys)) {
			if strings.HasPrefix(k, scope) {
				want = append(want, k)
			}
		}
		for s := range 12 {
			for _, w := range []int{1, 4, 16} {
				rng := rand.New(rand.NewSource(int64(s*100 + w)))
				var mu sync.Mutex
				coin := func() bool { mu.Lock(); defer mu.Unlock(); return rng.Intn(3) == 0 }
				opt := Options{Prefix: scope, Seed: s%2 == 0, SeedFirstPage: s%2 == 0, PageSize: 50}
				if s%3 == 0 {
					opt.SplitCoin = coin
				}
				f := newSorted(keys, s%4 == 3, int64(s))
				f.Omits, f.OmitsShort = true, s%5 == 1 // short final pages as well as empty ones
				got, st, err := runEnd(t, f, opt, w, true)
				what := fmt.Sprintf("scope %q seed %d workers %d", scope, s, w)
				if err == nil && !slices.Equal(got, want) {
					t.Fatalf("%s: %d of %d keys and no error (claims %d, ladders %d, contradicted %d)", what, len(got), len(want),
						st.Get(cEndClaims), st.Get(cEndLadders), st.Get(cEndContradicted))
				}
				if err != nil && !errors.Is(err, source.ErrOmitted) {
					t.Fatalf("%s: %v", what, err)
				}
			}
		}
	}
}

// A resume from a key inside the omitting folder: the sequential chain and
// the seed's single first page (the rest of the scope fits in one page)
// check their end too.
func TestEndCheckResumedChains(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	// The siblings hold 3,000 keys, more than a page; the rest of the scope
	// after the resume key (the last folder's) fits in one.
	keys := naraShape(1500)
	after := "census/006-State/00006.jpg"
	var rest int
	for _, k := range keys {
		if k > after {
			rest++
		}
	}
	for _, c := range []struct {
		name string
		opt  Options
	}{
		{"sequential", Options{Sequential: true, PageSize: 50}},
		{"seed first page", Options{Seed: true, SeedFirstPage: true, PageSize: 1000}},
	} {
		f := newSorted(keys, false, 1)
		f.Omits = true
		c.opt.Resume = &Resume{After: after}
		got, _, err := runEnd(t, f, c.opt, 4, false)
		if err != nil || len(got) >= rest {
			t.Fatalf("%s, check off: %d of %d keys, err %v: the fake does not omit keys", c.name, len(got), rest, err)
		}
		f = newSorted(keys, false, 1)
		f.Omits = true
		_, st, err := runEnd(t, f, c.opt, 4, true)
		if !errors.Is(err, source.ErrOmitted) {
			t.Fatalf("%s: err %v, want ErrOmitted (claims %d, ladders %d, found %d)", c.name, err,
				st.Get(cEndClaims), st.Get(cEndLadders), st.Get(cEndLadderFound))
		}
	}
}

// shortOnce answers the first data request that starts after a key with
// its first keep keys alone, as a final page, though keys follow; every
// other request truthfully.
type shortOnce struct {
	*sorted
	keep int
	mu   sync.Mutex
	done bool
}

func (s *shortOnce) List(ctx context.Context, in *keyrangetest.ListInput) (*keyrangetest.Page, error) {
	out, err := s.sorted.List(ctx, in)
	s.mu.Lock()
	defer s.mu.Unlock()
	if err == nil && !s.done && in.StartAfter != "" && in.ContinuationToken == "" && in.Delimiter == "" && len(out.Contents) > s.keep {
		s.done = true
		out = &keyrangetest.Page{Contents: out.Contents[:s.keep]}
	}
	return out, err
}

// A recovered page whose last key the provider refuses as a start bound
// (control characters, as S3): the chain goes on after it from the key's
// longest accepted prefix, never sending the key itself (review of #684:
// the restart sent it as start-after).
func TestEndCheckRestartAfterRefusedKey(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	var keys []string
	for i := range 10 {
		keys = append(keys, fmt.Sprintf("a/\x01k%d", i))
	}
	keys = append(keys, "z/1")
	// The fake refuses control characters in start-after, as S3 does.
	api := &shortOnce{sorted: newSorted(keys, false, 1), keep: 3}
	p, err := New(Options{Workers: 1, PageSize: 50, SplitCoin: func() bool { return false }},
		Description[Object]{Target: "test", Listing: Listing, Unbounded: true}, fetchFrom(api))
	if err != nil {
		t.Fatal(err)
	}
	p.witness(&Page[Object]{Prefixes: []string{"z/"}})
	b := &batches{}
	if err := p.expandRange(t.Context(), Range{lo: "a/", open: true, id: 1, born: fromSeed}, b); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(b.keys, keys) {
		t.Fatalf("listed %q, want %q", b.keys, keys)
	}
	if st := p.Stats(); st.Get(cEndRacedNew) != 1 {
		t.Fatalf("raced %d, want 1", st.Get(cEndRacedNew))
	}
}

// The resumed sequential chain's restart after a refused key goes through
// listAfter too (review of #685).
func TestEndCheckSequentialRestartAfterRefusedKey(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	var keys []string
	for i := range 10 {
		keys = append(keys, fmt.Sprintf("a/\x01k%d", i))
	}
	keys = append(keys, "z/1")
	api := &shortOnce{sorted: newSorted(keys, false, 1), keep: 3}
	p, err := New(Options{Workers: 1, PageSize: 50, Sequential: true, Resume: &Resume{After: "a/"}},
		Description[Object]{Target: "test", Listing: Listing, Unbounded: true}, fetchFrom(api))
	if err != nil {
		t.Fatal(err)
	}
	p.witness(&Page[Object]{Prefixes: []string{"z/"}})
	b := &batches{}
	if err := p.expandSequential(t.Context(), b); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(b.keys, keys) {
		t.Fatalf("listed %q, want %q", b.keys, keys)
	}
	if st := p.Stats(); st.Get(cEndRacedNew) != 1 {
		t.Fatalf("raced %d, want 1", st.Get(cEndRacedNew))
	}
}

// vanishing deletes key once it has been listed: a temporary or rotating
// object at the scope's end.
type vanishing struct {
	*sorted
	key  string
	mu   sync.Mutex
	seen bool
}

func (v *vanishing) List(ctx context.Context, in *keyrangetest.ListInput) (*keyrangetest.Page, error) {
	out, err := v.sorted.List(ctx, in)
	if err != nil {
		return nil, err
	}
	v.mu.Lock()
	defer v.mu.Unlock()
	keep := out.Contents[:0:0]
	for _, o := range out.Contents {
		if o.Key == v.key {
			if v.seen {
				continue
			}
			v.seen = true
		}
		keep = append(keep, o)
	}
	cp := *out
	cp.Contents = keep
	return &cp, nil
}

// The run's greatest witness deleted after it was listed: the check still
// catches an omitting store (review of #685: a gone witness accepted every
// later claim, 3,000 of 4,500 keys and no error).
func TestEndCheckDeletedGreatestWitness(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	keys := append(naraShape(1500), "zzz-tmp")
	var want []string
	for _, k := range slices.Sorted(slices.Values(keys)) {
		if k != "zzz-tmp" {
			want = append(want, k)
		}
	}
	for _, w := range []int{4, 16, 64} {
		for _, pageSize := range []int{100, 1000} {
			f := newSorted(keys, false, 1)
			f.Omits = true
			got, st, err := runEnd(t, &vanishing{sorted: f, key: "zzz-tmp"}, Options{Seed: true, SeedFirstPage: true, PageSize: pageSize}, w, true)
			got = slices.DeleteFunc(got, func(k string) bool { return k == "zzz-tmp" })
			if err == nil && !slices.Equal(got, want) {
				t.Fatalf("workers %d page %d: %d of %d keys and no error (gone %d, ladders %d)", w, pageSize, len(got), len(want),
					st.Get(cEndRacedGone), st.Get(cEndLadders))
			}
			if err != nil && !errors.Is(err, source.ErrOmitted) {
				t.Fatalf("workers %d page %d: %v", w, pageSize, err)
			}
		}
	}
}

// emptyTail ends the listing with a truncated page and an empty final one
// after it, as S3 may.
type emptyTail struct{ *sorted }

func (e *emptyTail) List(ctx context.Context, in *keyrangetest.ListInput) (*keyrangetest.Page, error) {
	if in.ContinuationToken == "end" {
		return &keyrangetest.Page{}, nil
	}
	out, err := e.sorted.List(ctx, in)
	if err == nil && !out.IsTruncated && len(out.Contents) > 0 && in.Delimiter == "" {
		cp := *out
		cp.IsTruncated, cp.NextContinuationToken = true, "end"
		out = &cp
	}
	return out, err
}

// A sequential resume after a key the provider refuses as a bound, every
// key at or below it, the chain ending on an empty page: the claim is after
// the last key listed, not the request's bound (review of #685: it was
// after the bound, below keys the chain had dropped, and restarted
// forever).
func TestEndCheckSequentialResumeBelowRefusedKey(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	api := &emptyTail{newSorted([]string{"a/\x01k0", "a/\x01k1", "a/\x01k2"}, false, 1)}
	p, err := New(Options{Workers: 1, PageSize: 50, Sequential: true, Resume: &Resume{After: "a/\x01k2"}},
		Description[Object]{Target: "test", Listing: Listing, Unbounded: true}, fetchFrom(api))
	if err != nil {
		t.Fatal(err)
	}
	ctx, cancel := context.WithTimeout(t.Context(), 10*time.Second)
	defer cancel()
	b := &batches{}
	if err := p.expandSequential(ctx, b); err != nil {
		st := p.Stats()
		t.Fatalf("%v after %d requests", err, st.Get(cRequests))
	}
	if st := p.Stats(); len(b.keys) != 0 || st.Get(cEndRacedNew) != 0 || st.Get(cRequests) > 10 {
		t.Fatalf("keys %q, raced %d, %d requests", b.keys, st.Get(cEndRacedNew), st.Get(cRequests))
	}
}

// appender writes a key at the scope's end on every request, modified now;
// the keys before it were modified long before the run (the test payload's
// Size stands for the epoch-microsecond mtime).
type appender struct {
	mu   sync.Mutex
	keys []string
	at   map[string]int64
}

func (a *appender) List(ctx context.Context, in *keyrangetest.ListInput) (*keyrangetest.Page, error) {
	a.mu.Lock()
	defer a.mu.Unlock()
	k := fmt.Sprintf("zz/%06d", len(a.at))
	a.keys, a.at[k] = append(a.keys, k), time.Now().UnixMicro()
	out, err := keyrangetest.NewSorted(a.keys, false, 1).List(ctx, in)
	if err != nil {
		return nil, err
	}
	for i := range out.Contents {
		out.Contents[i].Size = a.at[out.Contents[i].Key]
	}
	return out, nil
}

// A writer at the scope's end while the run lists: keys written since the
// run started neither contradict a claim nor keep a chain going (review of
// #685: each final page was chased after the new keys, with no bound).
func TestEndCheckWritesAtTheEndDoNotChase(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	api := &appender{at: map[string]int64{}}
	for i := range 300 {
		k := fmt.Sprintf("a/%04d", i)
		api.keys, api.at[k] = append(api.keys, k), 1
	}
	want := slices.Clone(api.keys)
	for _, w := range []int{1, 4, 16} {
		p, err := New(Options{Workers: w, PageSize: 20, Seed: true, SeedFirstPage: true},
			Description[Object]{Target: "test", Listing: Listing, Unbounded: true, Modified: func(o *Object) int64 { return o.Size }}, fetchFrom(api))
		if err != nil {
			t.Fatal(err)
		}
		c := &collect{}
		ctx, cancel := context.WithTimeout(t.Context(), 20*time.Second)
		_, err = order.Run[Range, Object](ctx, p, c, &Schema, order.Options{Workers: w, Budget: 500 * 256})
		cancel()
		st := p.Stats()
		if err != nil {
			t.Fatalf("workers %d: %v (claims %d, raced %d)", w, err, st.Get(cEndClaims), st.Get(cEndRacedNew))
		}
		got := slices.DeleteFunc(keysOf(c.rows), func(k string) bool { return strings.HasPrefix(k, "zz/") })
		if !slices.Equal(got, want) || st.Get(cEndRacedNew) != 0 || st.Get(cEndContradicted) != 0 {
			t.Fatalf("workers %d: %d of %d keys, raced %d, contradicted %d", w, len(got), len(want), st.Get(cEndRacedNew), st.Get(cEndContradicted))
		}
	}
}

// listAfter from a refused bound drops however many pages of keys lie
// below it (review of #685: past 1,024 pages it failed the run as a
// protocol violation).
func TestListAfterRefusedBoundManyPages(t *testing.T) {
	var keys []string
	for i := range 1200 {
		keys = append(keys, fmt.Sprintf("a/\x01k%04d", i))
	}
	keys = append(keys, "a/\x01z")
	p, err := New(Options{Workers: 1}, Description[Object]{Target: "test", Listing: Listing, Unbounded: true}, fetchFrom(newSorted(keys, false, 1)))
	if err != nil {
		t.Fatal(err)
	}
	out, err := p.listAfter(t.Context(), &Query{Max: 1}, "a/\x01k1199")
	if err != nil || len(out.Rows) != 1 || out.Rows[0].Key != "a/\x01z" {
		t.Fatalf("err %v rows %v", err, out)
	}
}

// A claim whose last key the provider refuses as a bound is confirmed, not
// left unverified (review of #685).
func TestLadderAfterRefusedKey(t *testing.T) {
	keys := []string{"a/\x01k0", "a/\x01k1", "a/\x01k2", "a/\x01k3"}
	p, err := New(Options{Workers: 1, PageSize: 2}, Description[Object]{Target: "test", Listing: Listing, Unbounded: true}, fetchFrom(newSorted(keys, false, 1)))
	if err != nil {
		t.Fatal(err)
	}
	if w, _, err := p.confirm(t.Context(), "a/\x01k1"); err != nil || w != "a/\x01k2" {
		t.Fatalf("confirm after a refused key: %q, %v", w, err)
	}
	if w, _, err := p.confirm(t.Context(), "a/\x01k3"); err != nil || w != "" {
		t.Fatalf("confirm after the last key: %q, %v", w, err)
	}
}

// A final page that reaches its range's hi, or --max-keys, ends the listing
// whatever follows: no claim is checked.
func TestEndCheckSkipsPagesThatEndAnyway(t *testing.T) {
	keys := []string{"a/1", "a/2", "a/3", "a/4", "z/1"}
	p, err := New(Options{Workers: 1, PageSize: 50, SplitCoin: func() bool { return false }},
		Description[Object]{Target: "test", Listing: Listing, Unbounded: true}, fetchFrom(newSorted(keys, false, 1)))
	if err != nil {
		t.Fatal(err)
	}
	p.witness(&Page[Object]{Prefixes: []string{"zz/"}})
	if err := p.expandRange(t.Context(), Range{lo: "a/1", hi: "a/3", id: 1, born: fromSeed}, &batches{}); err != nil {
		t.Fatal(err)
	}
	if st := p.Stats(); st.Get(cEndClaims) != 0 {
		t.Fatalf("%d claims checked on a page past hi", st.Get(cEndClaims))
	}
	q, err := New(Options{Workers: 1, PageSize: 50, Sequential: true, MaxKeys: 2, Resume: &Resume{After: "a/1"}},
		Description[Object]{Target: "test", Listing: Listing, Unbounded: true}, fetchFrom(newSorted(keys, false, 1)))
	if err != nil {
		t.Fatal(err)
	}
	q.witness(&Page[Object]{Prefixes: []string{"zz/"}})
	if err := q.expandSequential(t.Context(), &batches{}); err != nil {
		t.Fatal(err)
	}
	if st := q.Stats(); st.Get(cEndClaims) != 0 {
		t.Fatalf("%d claims checked on a page at --max-keys", st.Get(cEndClaims))
	}
}

// lieAt answers through f, except the first request each match matches,
// which gets that match's page, a final one: a service that ends a listing
// early, once at each place. More than limit requests fail, so a test that
// would loop fails instead.
func lieAt(f Fetch[Object], limit int64, lies ...lie) (Fetch[Object], *atomic.Int64) {
	var mu sync.Mutex
	done := make([]bool, len(lies))
	var calls atomic.Int64
	return func(ctx context.Context, q *Query) (*Page[Object], error) {
		if calls.Add(1) > limit {
			return nil, errors.New("request loop")
		}
		mu.Lock()
		for i, l := range lies {
			if !done[i] && l.match(q) {
				done[i] = true
				mu.Unlock()
				return l.page(), nil
			}
		}
		mu.Unlock()
		return f(ctx, q)
	}, &calls
}

// lie is a request lieAt answers with page instead.
type lie struct {
	match func(q *Query) bool
	page  func() *Page[Object]
}

// TestEndCheckYoungPagesBeyondBound: a claim after a, the key after it b
// young by its first eighteen versions (a page each) and old by the last.
// No search within its bound reaches the old version, so nothing settles
// that b is young: the check must never certify the claim (b's old
// version would be lost). A range may go on after a once, listing b's
// versions, the old one included, and end exactly; or stop the run, the end
// not confirmed; nothing else. A resumed sequential versions chain, which
// cannot list on after a final page, stops.
func TestEndCheckYoungPagesBeyondBound(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	v := newVersioned([]string{"a", "b"}, func(i int) int { return 1 + 18*i }, 1) // b: rows 1..18 young, 19 old
	for _, sequential := range []bool{false, true} {
		fetch, calls := lieAt(v.fetch, 200, lie{
			match: func(q *Query) bool { return q.Prefix == "" && q.After == "a" && q.Token == "" },
			page:  func() *Page[Object] { return &Page[Object]{} }, // the claim: nothing after a
		})
		opt := Options{Workers: 1, PageSize: 1, SplitCoin: func() bool { return false }}
		if sequential {
			opt.Sequential, opt.Resume = true, &Resume{After: "a"}
		}
		p, err := New(opt, Description[Object]{Target: "test", Listing: Listing, Groups: true, Unbounded: true, GroupID: sizeID, Detach: groupSchema.Detach,
			Modified: func(o *Object) int64 {
				if o.Size >= 1 && o.Size <= 18 {
					return time.Now().UnixMicro()
				}
				return 1
			}}, fetch)
		if err != nil {
			t.Fatal(err)
		}
		p.witness(&Page[Object]{Rows: v.rows[1:2]}) // b's newest version, young
		b := &batches{}
		if sequential {
			err = p.expandSequential(t.Context(), b)
		} else {
			err = p.expandRange(t.Context(), Range{lo: "a", open: true, id: 1, born: fromSeed}, b)
		}
		exact := err == nil && slices.Equal(sizes(b.rowsOf()), sizes(v.rows[1:]))
		stopped := errors.Is(err, source.ErrOmitted) && strings.Contains(err.Error(), "could not be confirmed")
		if !exact && !stopped || sequential && !stopped {
			t.Fatalf("sequential %v: err %v, rows %v, %d requests: want b's versions listed exactly, or the run stopped, the end not "+
				"confirmed (a sequential versions chain: stopped)", sequential, err, sizes(b.rowsOf()), calls.Load())
		}
	}
}

// youngBurst is a store of a/1, a/2, a/3, n young keys b/NN and the young
// witness c/9, and the claim a correct store answered after a/2 before the
// burst was written: a/3, final.
func youngBurst(n int) (keys []string, young map[string]bool, claim lie) {
	keys = []string{"a/1", "a/2", "a/3", "c/9"}
	young = map[string]bool{"c/9": true}
	for i := range n {
		k := fmt.Sprintf("b/%02d", i)
		keys, young[k] = append(keys, k), true
	}
	claim = lie{
		match: func(q *Query) bool { return q.Prefix == "" && q.Delimiter == "" && q.After == "a/2" && q.Token == "" },
		page:  func() *Page[Object] { return &Page[Object]{Rows: []Row{{Key: "a/3", Data: Object{Size: 1}}}} },
	}
	return keys, young, claim
}

// TestEndCheckYoungBurstNotOmitted: a correct store answered the claim
// after a/3 final, then twenty keys were written after it, before the young
// witness c/9. At page size 1 the answers asked again are truncated, their
// tokens advancing, and reach neither c/9 nor an older key within the
// bound: that is no omission, and nothing is certified either. The chain
// goes on after a/3, once, as when keys follow, and lists every key, the
// young ones included. Without a floor the ladder meets the burst; with
// one, the claim asked again does; a range, the resumed sequential chain
// and the seed's first page from a resume key alike.
func TestEndCheckYoungBurstNotOmitted(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	keys, young, claim := youngBurst(20)
	want := slices.Sorted(slices.Values(keys))[2:] // after a/2
	for _, chain := range []string{"range", "sequential", "seed"} {
		for _, floor := range []string{"", "a/1"} {
			if chain == "seed" && floor != "" {
				continue // a whole run: the seed lists before any ladder
			}
			fetch, calls := lieAt(fetchFrom(&aged{newSorted(keys, false, 1), young}), 500, claim)
			opt := Options{Workers: 1, PageSize: 1, SplitCoin: func() bool { return false }}
			switch chain {
			case "sequential":
				opt.Sequential, opt.Resume = true, &Resume{After: "a/2"}
			case "seed":
				opt.Seed, opt.SeedFirstPage, opt.Resume, opt.SplitCoin = true, true, &Resume{After: "a/2"}, nil
			}
			p, err := New(opt, Description[Object]{Target: "test", Listing: Listing, Unbounded: true,
				Modified: func(o *Object) int64 { return o.Size }}, fetch)
			if err != nil {
				t.Fatal(err)
			}
			var got []string
			switch chain {
			case "seed":
				c := &collect{}
				_, err = order.Run[Range, Object](t.Context(), p, c, &Schema, order.Options{Workers: 1, Budget: 500 * 256})
				got = keysOf(c.rows)
			default:
				p.witness(&Page[Object]{Rows: []Row{{Key: "c/9", Data: Object{Size: time.Now().UnixMicro()}}}})
				if floor != "" {
					lower(&p.seen.floor, floor)
				}
				b := &batches{}
				if chain == "range" {
					err = p.expandRange(t.Context(), Range{lo: "a/2", open: true, id: 1, born: fromSeed}, b)
				} else {
					err = p.expandSequential(t.Context(), b)
				}
				got = b.keys
			}
			// The search that ran out: the ladder's step, unless a floor
			// stands for it, or the seed listed the folder c/ past the claim.
			ranOut := cEndRanOutLadder
			if floor != "" || chain == "seed" {
				ranOut = cEndRanOutFollows
			}
			if st := p.Stats(); err != nil || !slices.Equal(got, want) || st.Get(cEndOmitted) != 0 || st.Get(cEndUnconfirmed) != 0 ||
				st.Get(cEndYoungContinued) != 1 || st.Get(ranOut) != 1 || st.Get(cEndYoungPages) < youngPages {
				t.Errorf("%s, floor %q: err %v, %d requests, listed %q, omitted %d, unconfirmed %d, continued %d, ran out %d (ladder %d, "+
					"exists %d, follows %d), young pages %d: want every key after a/2, no error, one continuation", chain, floor, err,
					calls.Load(), got, st.Get(cEndOmitted), st.Get(cEndUnconfirmed), st.Get(cEndYoungContinued), st.Get(ranOut),
					st.Get(cEndRanOutLadder), st.Get(cEndRanOutExists), st.Get(cEndRanOutFollows), st.Get(cEndYoungPages))
			}
		}
	}
}

// TestEndCheckYoungBurstRecurs: as TestEndCheckYoungBurstNotOmitted, but
// the burst is forty young keys and the store ends the listing early again
// inside it, after b/05, while the chain goes on after a/3: the search past
// young keys runs out a second time on the same chain, and the run stops,
// the end not confirmed, after one continuation; the writer is not chased.
// A range whose parent (or seed) listed on already ("child") stops at its
// first.
func TestEndCheckYoungBurstRecurs(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	keys, young, claim := youngBurst(40)
	api := &aged{newSorted(keys, false, 1), young}
	inner := fetchFrom(api)
	for _, chain := range []string{"range", "sequential", "child"} {
		// The chain goes on after a/3 (the only request after it in the
		// scope: the ladder's are in a/ and after a0) and follows tokens:
		// its page that holds b/05 is the one called final.
		var mu sync.Mutex
		armed, lied := false, false
		again := func(ctx context.Context, q *Query) (*Page[Object], error) {
			out, err := inner(ctx, q)
			mu.Lock()
			defer mu.Unlock()
			armed = armed || q.Prefix == "" && q.After == "a/3" && q.Token == ""
			if err == nil && armed && !lied && q.Token != "" && q.Prefix == "" && len(out.Rows) == 1 && out.Rows[0].Key == "b/05" {
				lied = true
				out.Truncated, out.Token = false, ""
			}
			return out, err
		}
		fetch, calls := lieAt(again, 500, claim)
		opt := Options{Workers: 1, PageSize: 1, SplitCoin: func() bool { return false }}
		if chain == "sequential" {
			opt.Sequential, opt.Resume = true, &Resume{After: "a/2"}
		}
		p, err := New(opt, Description[Object]{Target: "test", Listing: Listing, Unbounded: true,
			Modified: func(o *Object) int64 { return o.Size }}, fetch)
		if err != nil {
			t.Fatal(err)
		}
		p.witness(&Page[Object]{Rows: []Row{{Key: "c/9", Data: Object{Size: time.Now().UnixMicro()}}}})
		b := &batches{}
		switch chain {
		case "sequential":
			err = p.expandSequential(t.Context(), b)
		default:
			err = p.expandRange(t.Context(), Range{lo: "a/2", open: true, id: 1, born: fromUpper, ranOut: chain == "child"}, b)
		}
		st := p.Stats()
		continued := int64(1)
		if chain == "child" {
			continued = 0
		}
		if !errors.Is(err, source.ErrOmitted) || !strings.Contains(err.Error(), "could not be confirmed") || st.Get(cEndUnconfirmed) != 1 ||
			st.Get(cEndOmitted) != 0 || lied != (continued == 1) || st.Get(cEndYoungContinued) != continued {
			t.Errorf("%s: err %v, %d requests, listed %q, unconfirmed %d, omitted %d, lied %v, continued %d: want the run stopped, the end "+
				"not confirmed, after one continuation (none for a child)", chain, err, calls.Load(), b.keys, st.Get(cEndUnconfirmed), st.Get(cEndOmitted), lied,
				st.Get(cEndYoungContinued))
		}
	}
}

// splits is an emitter that keeps the ranges a range hands on.
type splits struct {
	batches
	children []Range
}

func (s *splits) Child(r Range) error {
	s.children = append(s.children, r)
	return nil
}

// TestEndCheckRanOutInherited: once a chain has listed on past young keys
// it could not settle, so has every range it becomes: both children of a
// split, every tile of a seed whose first page listed on, and the pieces a
// tile is cut into around reused spans. A second run-out on any of them
// stops the run (TestEndCheckYoungBurstRecurs, "child").
func TestEndCheckRanOutInherited(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	keys, young, claim := youngBurst(20)
	engine := func(t *testing.T, opt Options) *Engine[Object] {
		fetch, _ := lieAt(fetchFrom(&aged{newSorted(keys, false, 1), young}), 500, claim)
		p, err := New(opt, Description[Object]{Target: "test", Listing: Listing, Unbounded: true,
			Modified: func(o *Object) int64 { return o.Size }}, fetch)
		if err != nil {
			t.Fatal(err)
		}
		return p
	}
	handedOn := func(t *testing.T, p *Engine[Object], e *splits, want int) {
		t.Helper()
		st := p.Stats()
		if n := st.Get(cEndYoungContinued); n != 1 || len(e.children) < want {
			t.Fatalf("continued %d, %d ranges handed on: want one continuation and at least %d ranges", n, len(e.children), want)
		}
		for _, r := range e.children {
			if !r.ranOut {
				t.Errorf("range (%q, %q] open %v (born %v) does not carry the continuation", r.lo, r.hi, r.open, r.born)
			}
		}
	}
	t.Run("split", func(t *testing.T) {
		p := engine(t, Options{Workers: 1, PageSize: 1, SplitCoin: func() bool { return true }})
		p.witness(&Page[Object]{Rows: []Row{{Key: "c/9", Data: Object{Size: time.Now().UnixMicro()}}}})
		e := &splits{}
		if err := p.expandRange(t.Context(), Range{lo: "a/2", open: true, id: 1, born: fromSeed}, e); err != nil {
			t.Fatal(err)
		}
		handedOn(t, p, e, 2)
	})
	t.Run("seed", func(t *testing.T) {
		p := engine(t, Options{Workers: 4, PageSize: 1, Seed: true, SeedFirstPage: true, Resume: &Resume{After: "a/2"}})
		e := &splits{}
		if err := p.expandSeed(t.Context(), e); err != nil {
			t.Fatal(err)
		}
		handedOn(t, p, e, 2)
	})
	t.Run("reused spans", func(t *testing.T) {
		p := engine(t, Options{Workers: 1, Resume: &Resume{After: "a"}})
		p.Reuse([]source.Span{{Lo: "b", Hi: "c"}})
		pieces := p.aroundReuse([]Range{{lo: "a", open: true, id: 1, born: fromSeed, ranOut: true}})
		gaps := 0
		for _, r := range pieces {
			if r.kind == reused {
				continue
			}
			gaps++
			if !r.ranOut {
				t.Errorf("piece (%q, %q] open %v does not carry the continuation", r.lo, r.hi, r.open)
			}
		}
		if gaps != 2 {
			t.Fatalf("%d pieces around the reused span, want 2", gaps)
		}
	})
}
