// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package order

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
)

// planned is a provider whose root is a plan (source.Planning): tile i
// lists rows[i] keys "t%04d-%05d" in pages of page rows, and the plan
// tells the window est[i] (rows[i] when unset). ready tiles are readable
// (-1: all; a test raises it and calls wake), failAt fails Next at that
// tile (-1: never); hold[i], when set, holds tile i after its first page
// until closed. refused counts the tiles the window refused (admit said
// no), boundAfter the refusals counted when the window first told the plan
// it binds (-1: never).
type planned struct {
	tiles, page int
	rows, est   []int
	failAt      int
	failErr     error
	hold        map[int]chan struct{}
	sizes       source.PlanSizes

	mu                  sync.Mutex
	next                int
	ready               int
	wake                func()
	refused, boundAfter int

	listing  atomic.Int64 // tiles in Expand
	finished atomic.Int64 // tiles listed through
	// held is the tiles waiting on their hold now, heldByDrainer of them
	// expanded by the drainer itself (not a worker).
	held, heldByDrainer atomic.Int64
}

func newPlanned(tiles, rows, page int) *planned {
	p := &planned{tiles: tiles, page: page, failAt: -1, ready: -1, hold: map[int]chan struct{}{}, boundAfter: -1}
	for range tiles {
		p.rows = append(p.rows, rows)
		p.est = append(p.est, rows)
	}
	return p
}

func (p *planned) Planner() source.Planner[int] { return p }
func (p *planned) Root() int                    { return -1 }
func (p *planned) Sizes() source.PlanSizes      { return p.sizes }

func (p *planned) Bound(on bool) {
	p.mu.Lock()
	defer p.mu.Unlock()
	if on && p.boundAfter < 0 {
		p.boundAfter = p.refused
	}
}

func (p *planned) Start(_ context.Context, wake func()) func() {
	p.mu.Lock()
	p.wake = wake
	p.mu.Unlock()
	return func() {}
}

func (p *planned) Next(admit func(int64) bool) (int, bool, bool, error) {
	p.mu.Lock()
	defer p.mu.Unlock()
	switch {
	case p.next == p.failAt:
		return 0, false, false, p.failErr
	case p.next == p.tiles:
		return 0, false, true, nil
	case p.ready >= 0 && p.next >= p.ready:
		return 0, false, false, nil
	case !admit(int64(p.est[p.next])):
		p.refused++
		return 0, false, false, nil
	}
	p.next++
	return p.next - 1, true, false, nil
}

// setReady makes n tiles readable and wakes the run, as a prior's reader.
func (p *planned) setReady(n int) {
	p.mu.Lock()
	p.ready = n
	w := p.wake
	p.mu.Unlock()
	w()
}

func (p *planned) admitted() int {
	p.mu.Lock()
	defer p.mu.Unlock()
	return p.next
}

func (p *planned) key(i, j int) string { return fmt.Sprintf("t%04d-%05d", i, j) }

func (p *planned) Expand(ctx context.Context, i int, e source.Emitter[int, tp]) error {
	if i < 0 {
		return errors.New("the plan root expanded")
	}
	p.listing.Add(1)
	defer p.listing.Add(-1)
	for j := 0; j < p.rows[i]; j += p.page {
		rows := make([]schema.Row[tp], 0, p.page)
		for k := j; k < min(j+p.page, p.rows[i]); k++ {
			rows = append(rows, schema.Row[tp]{Key: p.key(i, k)})
		}
		if err := e.Rows(rows); err != nil {
			return err
		}
		if h := p.hold[i]; h != nil && j == 0 {
			d := int64(0)
			if em, ok := e.(*emitter[int, tp]); ok && em.drainer {
				d = 1
			}
			p.heldByDrainer.Add(d)
			p.held.Add(1)
			select {
			case <-h:
			case <-ctx.Done():
			}
			p.held.Add(-1)
			p.heldByDrainer.Add(-d)
			if err := ctx.Err(); err != nil {
				return context.Cause(ctx)
			}
		}
	}
	p.finished.Add(1)
	return nil
}

func (p *planned) keys() []string {
	var out []string
	for i := range p.tiles {
		for k := range p.rows[i] {
			out = append(out, p.key(i, k))
		}
	}
	return out
}

// runPlanned runs p to its end within a minute (a hold never released is
// a failure of the fixture, not a release by time).
func runPlanned(t *testing.T, p *planned, opt Options) (Stats, []string, error) {
	t.Helper()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	c := &collect{}
	st, err := Run[int, tp](ctx, p, c, &testSchema, opt)
	return st, c.keys, err
}

// TestWindowBoundsRowsAhead: with the first tile held after its first page
// (the frontier stalled), workers admit tiles only while the tiles' charges
// fit the window (the budget, in rows, without spill), then wait at the
// window holding no range; released, the run lists every key once, in
// order. No more tiles are held at once than the window holds, and the
// rows charged to them never pass it.
func TestWindowBoundsRowsAhead(t *testing.T) {
	const tiles, rows, page, budget = 40, 1000, 100, 3000
	p := newPlanned(tiles, rows, page)
	release := make(chan struct{})
	p.hold[0] = release
	var once sync.Once
	var admittedAtRelease, listingAtRelease int64
	hookWait = func(site string) {
		// Every tile the window holds besides the stalled one is listed
		// and its worker waits at the window: release the frontier.
		if site == waitWindow && p.finished.Load() == budget/rows-1 {
			once.Do(func() {
				admittedAtRelease, listingAtRelease = int64(p.admitted()), p.listing.Load()
				close(release)
			})
		}
	}
	defer func() { hookWait = nil }()
	st, got, err := runPlanned(t, p, Options{Workers: 4, Budget: budget})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, p.keys()) {
		t.Fatalf("%d keys, want %d", len(got), len(p.keys()))
	}
	w := st.Window
	if admittedAtRelease != budget/rows || listingAtRelease != 1 {
		t.Fatalf("at the release: %d tiles admitted (want %d), %d listing (want only the stalled one)", admittedAtRelease, budget/rows, listingAtRelease)
	}
	if w == nil || w.Tiles != tiles || w.Waits[WindowRows] == 0 || w.PeakWaiters == 0 || w.PeakTiles > budget/rows || w.PeakCreditRows > budget || w.BoundBy != WindowBudget {
		t.Fatalf("window %+v", w)
	}
}

// TestWindowSmallerThanATile: a window of fewer rows than any tile admits
// none by itself; the drainer, having drained every admitted tile, admits
// the next regardless, so the run lists one tile at a time and completes.
func TestWindowSmallerThanATile(t *testing.T) {
	p := newPlanned(12, 500, 100)
	st, got, err := runPlanned(t, p, Options{Workers: 4, Budget: 50})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, p.keys()) {
		t.Fatalf("%d keys, want %d", len(got), len(p.keys()))
	}
	if w := st.Window; w == nil || w.Tiles != 12 || w.Forced != 12 || w.PeakTiles != 1 {
		t.Fatalf("window %+v", w)
	}
}

// TestRefusalBinds: the window, smaller than a tile (half a small spill
// cap), binds at its first refusal whoever asks. A worker first: the drainer
// is held until a worker waits at the window, and the plan is told the
// window binds by then, at that one refusal. The drainer first: the workers
// wait idle on a plan with nothing readable, the tiles become readable
// without a wake so only the drainer goes on, and it admits the first tile
// past the refusal, which binds the window before any worker is refused.
func TestRefusalBinds(t *testing.T) {
	const workers = 2
	for _, tc := range []struct {
		first string
		ready int    // tiles readable before the drainer starts
		site  string // the wait that shows the first has asked
		waits int    // ... once this many have started
		// The refusals counted when the plan was first told the window
		// binds (-1: not yet), before the drainer starts and at the end.
		before, after int
	}{
		{"worker", -1, waitWindow, 1, 1, 1},
		{"drainer", 0, waitIdle, workers, -1, 0},
	} {
		t.Run(tc.first, func(t *testing.T) {
			p := newPlanned(6, 1000, 100)
			p.ready = tc.ready
			asked := make(chan struct{})
			n := 0
			hookWait = func(site string) {
				if site == tc.site {
					if n++; n == tc.waits {
						close(asked)
					}
				}
			}
			engaged, before := false, 0
			hookBeforeDrain = func() {
				select {
				case <-asked:
					engaged = true
				case <-time.After(prompt):
				}
				p.mu.Lock()
				before, p.ready = p.boundAfter, -1
				p.mu.Unlock()
			}
			defer func() { hookWait, hookBeforeDrain = nil, nil }()
			st, got, err := runPlanned(t, p, Options{Workers: workers, Budget: 300, SpillDir: t.TempDir(), SpillMax: 64 << 10})
			if err != nil {
				t.Fatal(err)
			}
			if !engaged {
				t.Fatalf("no %s wait before the drainer started", tc.site)
			}
			if !slices.Equal(got, p.keys()) {
				t.Fatalf("%d keys, want %d", len(got), len(p.keys()))
			}
			if w := st.Window; w == nil || w.Forced == 0 || before != tc.before || p.boundAfter != tc.after {
				t.Fatalf("window %+v: the plan told the window binds after %d refusals before the drainer started, %d at the end (-1: never), want %d and %d",
					w, before, p.boundAfter, tc.before, tc.after)
			}
		})
	}
}

// TestPlanWaitWakes: the drainer, every admitted tile drained and the
// plan's next tile not yet read, waits at the plan, and listing is not done
// (the plan root stays open until the plan ends, though every range
// admitted is); the reader's wake releases it, and the run completes, its
// listing done once.
func TestPlanWaitWakes(t *testing.T) {
	p := newPlanned(6, 300, 100)
	p.ready = 2
	ch := waits(t)
	done := make(chan error, 1)
	var got []string
	var listed atomic.Int64
	go func() {
		var err error
		_, got, err = runPlanned(t, p, Options{Workers: 2, Budget: 1 << 20, ListingDone: func() { listed.Add(1) }})
		done <- err
	}()
	expectWait(t, ch, waitPlan)
	if p.admitted() != 2 || p.finished.Load() != 2 || listed.Load() != 0 {
		t.Fatalf("at the plan's wait: %d tiles admitted, %d listed (want 2 each), listing done %d times (want none)", p.admitted(), p.finished.Load(), listed.Load())
	}
	p.setReady(-1)
	if err := expect(t, done, "plan"); err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, p.keys()) || listed.Load() != 1 {
		t.Fatalf("%d keys, want %d; listing done %d times", len(got), len(p.keys()), listed.Load())
	}
}

// TestPlanFailureStopsTheStream: the plan failing after some tiles fails
// the run with its error, never ends it as complete: what the sink
// received is a prefix of the keyspace, and no tile after the failure was
// admitted.
func TestPlanFailureStopsTheStream(t *testing.T) {
	for _, w := range []int{1, 4} {
		p := newPlanned(10, 300, 100)
		p.failAt, p.failErr = 5, errors.New("the prior's reader failed")
		st, got, err := runPlanned(t, p, Options{Workers: w, Budget: 1 << 20})
		if !errors.Is(err, p.failErr) {
			t.Fatalf("w%d: %v, want the plan's error", w, err)
		}
		if want := p.keys(); len(got) > 5*300 || !slices.Equal(got, want[:len(got)]) {
			t.Fatalf("w%d: %d keys handed on, not a prefix of the first 5 tiles", w, len(got))
		}
		if !st.ListingDone.IsZero() {
			t.Fatalf("w%d: a failed plan finished the listing", w)
		}
	}
}

// TestWindowCancelWhileWaiting: a run whose workers wait at the window
// behind a stalled frontier, and whose drainer waits on it, returns
// promptly when cancelled.
func TestWindowCancelWhileWaiting(t *testing.T) {
	p := newPlanned(20, 1000, 100)
	p.hold[0] = make(chan struct{}) // never released
	ch := waits(t)
	ctx, cancel := context.WithCancel(context.Background())
	done := make(chan error, 1)
	go func() {
		_, err := Run[int, tp](ctx, p, &collect{}, &testSchema, Options{Workers: 4, Budget: 2000})
		done <- err
	}()
	expectWait(t, ch, waitWindow)
	cancel()
	if err := expect(t, done, "window"); !errors.Is(err, context.Canceled) {
		t.Fatalf("%v, want the cancellation", err)
	}
}

// TestWindowGrowthGuard: a tile that lists past growthFactor times its
// expectation stops admission until the frontier passes it (the window
// waits as "growth"), whatever room the rows leave; the run completes.
func TestWindowGrowthGuard(t *testing.T) {
	p := newPlanned(30, 300, 50)
	p.rows[1], p.est[1] = 3000, 300 // grown tenfold since the prior
	release := make(chan struct{})
	for i := range p.tiles { // every tile but the grown one held until the first wait
		if i != 1 {
			p.hold[i] = release
		}
	}
	var once sync.Once
	var admitted int
	hookWait = func(site string) {
		// The grown tile listed through and its worker refused for it
		// (every other tile is held): release the rest.
		if site == waitWindow && p.finished.Load() == 1 {
			once.Do(func() { admitted = p.admitted(); close(release) })
		}
	}
	defer func() { hookWait = nil }()
	st, got, err := runPlanned(t, p, Options{Workers: 4, Budget: 1 << 20})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, p.keys()) {
		t.Fatalf("%d keys, want %d", len(got), len(p.keys()))
	}
	if w := st.Window; w == nil || w.Grown == 0 || w.Waits[WindowGrowth] == 0 || admitted >= p.tiles {
		t.Fatalf("window %+v, %d tiles admitted at the first wait", w, admitted)
	}
}

// TestWindowSpillCapHeld: with spill capped, the window takes half the cap
// over the spilled rows' bytes (bound_by spill_cap) and refuses tiles once
// live spill passes half the cap, so a stalled frontier never makes the
// disk budget refuse a frame; released, the run lists every key.
func TestWindowSpillCapHeld(t *testing.T) {
	p := newPlanned(300, 100, 50)
	release := make(chan struct{})
	p.hold[0] = release
	var once sync.Once
	hookWait = func(site string) {
		if (site == waitWindow || site == waitIdle || site == waitPublish) && p.finished.Load() > 2 {
			once.Do(func() { close(release) })
		}
	}
	defer func() { hookWait = nil }()
	st, got, err := runPlanned(t, p, Options{Workers: 4, Budget: 300, SpillDir: t.TempDir(), SpillMax: 64 << 10})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(got, p.keys()) {
		t.Fatalf("%d keys, want %d", len(got), len(p.keys()))
	}
	w := st.Window
	if w == nil || w.BoundBy != WindowSpillCap || w.Waits[WindowRows]+w.Waits[WindowSpill] == 0 || st.SpillRows == 0 || st.SpillRefused != 0 {
		t.Fatalf("window %+v, spilled %d rows, refused %d frames", w, st.SpillRows, st.SpillRefused)
	}
}

// TestWindowFollowsGrownDisk: under a cap that follows the disk, a stalled
// frontier holds the window at the cap (workers wait at the window, no
// frame refused, so no frame rereads the free space); the filesystem
// grows while the frontier is still held, and the follower's recheck
// raises the cap and wakes the window, which admits further tiles with no
// other stimulus; released, the run lists every key. The filesystem is the
// test's: its size less the live spill is the free space.
func TestWindowFollowsGrownDisk(t *testing.T) {
	followFast(t)
	const capBytes = 64 << 10
	g := &Gauges{}
	var size atomic.Int64
	size.Store(capBytes)
	freeBytes = func(string) int64 { return size.Load() - g.spill.n.Load() }
	p := newPlanned(300, 100, 50)
	release, steady := make(chan struct{}), make(chan struct{})
	p.hold[0] = release
	var once sync.Once
	const workers = 4
	hookWait = func(site string) {
		// Every tile admitted but the held one listed through, and every
		// worker waiting, at the window or idle, but the held tile's when
		// a worker (not the drainer) expands it; one at least at the
		// window (this one is told before it is counted): nothing else
		// moves.
		if site != waitWindow && site != waitIdle && site != waitAhead {
			return
		}
		atWindow := g.windowWait.n.Load()
		if site == waitWindow {
			atWindow++
		}
		busy := 1 - p.heldByDrainer.Load() // the held tile's worker
		if p.held.Load() == 1 && p.finished.Load() > 2 && p.finished.Load() == int64(p.admitted()-1) && atWindow > 0 &&
			g.windowWait.n.Load()+g.idleWait.n.Load()+1 == workers-busy {
			once.Do(func() { close(steady) })
		}
	}
	defer func() { hookWait = nil }()
	type result struct {
		st   Stats
		keys []string
		err  error
	}
	res := make(chan result, 1)
	go func() {
		st, keys, err := runPlanned(t, p, Options{Workers: workers, Budget: 300, SpillDir: t.TempDir(), SpillMax: capBytes, SpillShare: 1, Gauges: g})
		res <- result{st, keys, err}
	}()
	select {
	case <-steady:
	case <-time.After(30 * time.Second):
		t.Logf("finished %d admitted %d gauges %+v window waits %d", p.finished.Load(), p.admitted(), g.Snapshot(), g.windowWait.n.Load())
		close(release)
		<-res
		t.Fatal("the window never held the run")
	}
	held := p.admitted()
	size.Store(1 << 40) // the disk grown under the live run
	deadline := time.Now().Add(10 * time.Second)
	for p.admitted() == held {
		if time.Now().After(deadline) {
			close(release)
			<-res
			t.Fatalf("no tile admitted past %d after the disk grew", held)
		}
		time.Sleep(time.Millisecond)
	}
	close(release)
	r := <-res
	if r.err != nil {
		t.Fatal(r.err)
	}
	if !slices.Equal(r.keys, p.keys()) {
		t.Fatalf("%d keys, want %d", len(r.keys), len(p.keys()))
	}
	if st := r.st; st.SpillRefused != 0 || st.SpillMaxRecheckRaised == 0 || st.SpillMax <= capBytes || st.Window.Waits[WindowRows]+st.Window.Waits[WindowSpill] == 0 {
		t.Fatalf("refused %d, cap %d raised %d times (%d by %d rechecks), window %+v", st.SpillRefused, st.SpillMax, st.SpillMaxRaised, st.SpillMaxRecheckRaised, st.SpillMaxRechecks, st.Window)
	}
}

// TestWindowTarget: with a disk and a budget that hold far more, the
// window is its target (windowTarget: bound_by rows), or the rows the plan
// sets (the diag knob: bound_by set), the tiles held never charging more;
// under a small spill cap the cap's bound applies first; the run
// completes.
func TestWindowTarget(t *testing.T) {
	for _, tc := range []struct {
		sizes source.PlanSizes
		by    string
		rows  int64
	}{
		{source.PlanSizes{}, WindowTarget, windowTarget},
		{source.PlanSizes{WindowRows: 500}, WindowSet, 500},
	} {
		p := newPlanned(40, 100, 50)
		p.sizes = tc.sizes
		st, got, err := runPlanned(t, p, Options{Workers: 4, Budget: 1 << 20, SpillDir: t.TempDir()})
		if err != nil {
			t.Fatal(err)
		}
		if !slices.Equal(got, p.keys()) {
			t.Fatalf("%s: %d keys, want %d", tc.by, len(got), len(p.keys()))
		}
		if w := st.Window; w == nil || w.BoundBy != tc.by || w.Rows != tc.rows || w.PeakCreditRows > tc.rows {
			t.Fatalf("%s: window %+v, want %d rows", tc.by, w, tc.rows)
		}
	}
	p := newPlanned(40, 100, 50)
	p.sizes = source.PlanSizes{WindowRows: 1 << 30}
	st, _, err := runPlanned(t, p, Options{Workers: 4, Budget: 1 << 20, SpillDir: t.TempDir(), SpillMax: 4 << 10})
	if err != nil || st.Window.BoundBy != WindowSpillCap {
		t.Fatalf("a small cap under a large target: %v, window %+v", err, st.Window)
	}
}

// fencedPlanned is planned with durable spill: each tile declares its span
// (t%04d of its index, of the next] and a fence after every page and at
// its end, so a tile that spills seals a certificate.
type fencedPlanned struct{ *planned }

func (f fencedPlanned) Fences() bool { return true }

func (f fencedPlanned) Expand(ctx context.Context, i int, e source.Emitter[int, tp]) error {
	if i < 0 {
		return errors.New("the plan root expanded")
	}
	p := f.planned
	fence := e.(source.Fencer)
	fence.Span(fmt.Sprintf("t%04d", i), fmt.Sprintf("t%04d", i+1), false)
	p.listing.Add(1)
	defer p.listing.Add(-1)
	for j := 0; j < p.rows[i]; j += p.page {
		end := min(j+p.page, p.rows[i])
		rows := make([]schema.Row[tp], 0, end-j)
		for k := j; k < end; k++ {
			rows = append(rows, schema.Row[tp]{Key: p.key(i, k), Data: tp{Size: int64(k), ETag: "etag"}})
		}
		if err := e.Rows(rows); err != nil {
			return err
		}
		fence.Fence(p.key(i, end-1), false)
		if h := p.hold[i]; h != nil && j == 0 {
			select {
			case <-h:
			case <-ctx.Done():
				return context.Cause(ctx)
			}
		}
	}
	fence.Fence(fmt.Sprintf("t%04d", i+1), false)
	p.finished.Add(1)
	return nil
}

// pacedSink is collect behind a writer the durable spill's unlinks keep up
// with, as a part writer is beside a flusher cycling every 100 ms: a batch
// waits for the unlinks queued before it.
type pacedSink struct {
	collect
	c        *Cache
	unlinked chan struct{}
}

func (s *pacedSink) Write(ctx context.Context, segs [][]schema.Row[tp]) error {
	for behind, waiting := s.c.Behind(); behind > waiting; behind, waiting = s.c.Behind() {
		select {
		case <-s.unlinked:
		case <-ctx.Done():
			return context.Cause(ctx)
		}
	}
	return s.collect.Write(ctx, segs)
}

// TestWindowShrinksToTheSpillCap: far more workers than a small spill cap
// can serve, tiles finishing out of order (every eighth tile stalls after
// its first page until a worker waits), a fresh counted prior, durable
// spill whose drained certificates wait for a K that never comes (no part
// is published), a writer the unlinks keep up with. The spill behind the
// output does not hold the window: it is evicted while live spill is past
// half the cap, so the spill ahead holds the window, which shrinks to what
// the cap serves (bound by spill_cap) instead of closing on spill the
// writer has passed and crawling on the drainer's forced admissions
// (counted against the gate, 295 of 320 tiles were forced). No frame is
// refused and every key is handed on once, in order. The spill gate itself
// refuses a tile only while evicted certificates' unlinks are in flight
// (TestWindowWaitsForEvictedCredit); when the flusher returns every credit
// before a worker asks (Windows CI, once in 85), the window's rows, which
// are the cap's, hold it alone. When the gate did refuse, it held the
// window below those rows.
func TestWindowShrinksToTheSpillCap(t *testing.T) {
	const tiles, rows, page = 320, 120, 30
	p := newPlanned(tiles, rows, page)
	var holds []chan struct{}
	for i := 8; i < tiles; i += 8 {
		h := make(chan struct{})
		p.hold[i], holds = h, append(holds, h)
	}
	var released int
	hookWait = func(site string) {
		// A worker waits: the oldest stalled tile goes on (mu held).
		if (site == waitWindow || site == waitIdle || site == waitPublish) && released < len(holds) {
			close(holds[released])
			released++
		}
	}
	defer func() { hookWait = nil }()
	interval := flushInterval
	flushInterval = 0 // a cycle whenever one is queued
	defer func() { flushInterval = interval }()
	unlinked := make(chan struct{}, 1)
	defer SetDurableEvents(func(e string) {
		if e == "unlinked" {
			select {
			case unlinked <- struct{}{}:
			default:
			}
		}
	})()
	c, _, _ := newDurable(t)
	if err := c.Start(slots(4096), 0, nil); err != nil {
		t.Fatal(err)
	}
	defer c.Close()
	ctx, cancel := context.WithTimeout(context.Background(), time.Minute)
	defer cancel()
	sink := &pacedSink{c: c, unlinked: unlinked}
	st, err := Run[int, tp](ctx, fencedPlanned{p}, sink, &testSchema, Options{Workers: 64, Budget: 240, SpillDir: t.TempDir(), SpillMax: 48 << 10, Durable: c})
	if err != nil {
		t.Fatal(err)
	}
	if !slices.Equal(sink.keys, p.keys()) {
		t.Fatalf("%d keys, want %d", len(sink.keys), len(p.keys()))
	}
	w := st.Window
	t.Logf("window %+v; spilled %d rows, peak %d, refused %d; durable %+v", w, st.SpillRows, st.SpillPeak, st.SpillRefused, c.Report())
	if !st.Durable || c.st.SealedFiles.Load() == 0 || w.PeakBehindBytes == 0 {
		t.Fatalf("no certificate drained behind the output: the arm proves nothing")
	}
	if st.SpillRefused != 0 || w.Forced > tiles/20 {
		t.Fatalf("refused %d frames, %d of %d tiles forced: the window crawled", st.SpillRefused, w.Forced, w.Tiles)
	}
	if w.BoundBy != WindowSpillCap || w.Evicted == 0 || w.Waits[WindowRows]+w.Waits[WindowSpill] == 0 {
		t.Fatalf("the spill cap did not bind the window: %+v", w)
	}
	if w.Waits[WindowSpill] > 0 && (w.SpillRows == 0 || w.SpillRows >= w.Rows) {
		t.Fatalf("the spill gate did not hold the window below its rows: %+v", w)
	}
}

// TestWindowWaitsForEvictedCredit: the spill gate holds the window while
// the certificates it evicted are unlinked. A cap of 64 MiB, 56 MiB live,
// 32 MiB of it drained certificates waiting for K (four of 8 MiB): three
// are evicted, and until their unlinks land the 24 MiB they hold stays live
// beside the 24 MiB ahead, past half the cap: the gate refuses, and asked
// again before the flusher's next cycle refuses without evicting more.
func TestWindowWaitsForEvictedCredit(t *testing.T) {
	const mib = 1 << 20
	c, _, _ := newDurable(t) // not started: no unlink lands
	defer c.Close()
	for range 4 {
		c.drainedFile(&Cert{certified: true, charged: 8 * mib})
	}
	o := &run[int, tp]{sp: &spiller[tp]{cache: c}, win: &window[int, tp]{}}
	o.sp.max.Store(64 * mib)
	o.sp.live.Store(56 * mib)
	for i := range 2 {
		if !o.spillRefuses() || o.win.st.Evicted != 3 {
			t.Fatalf("check %d: admitted, or evicted %d certificates, want refused with 3", i, o.win.st.Evicted)
		}
	}
	if behind, waiting := c.Behind(); behind != 32*mib || waiting != 8*mib {
		t.Fatalf("behind %d, waiting %d; want 32 MiB, 8 MiB", behind, waiting)
	}
}

// TestWindowEvictsOnlyTheExcess: the spill gate checked again before the
// flusher's next cycle (a cap of 64 MiB, 48 MiB live, 32 MiB of it drained
// certificates waiting for K, in four of 8 MiB) evicts the 16 MiB past half
// the cap once: the certificates it retired are credit on its way until
// their unlinks land, not an excess to evict again. Counting only what
// waits, the second check retired the other two.
func TestWindowEvictsOnlyTheExcess(t *testing.T) {
	const mib = 1 << 20
	c, _, _ := newDurable(t) // not started: no unlink lands
	defer c.Close()
	for range 4 {
		c.drainedFile(&Cert{certified: true, charged: 8 * mib})
	}
	o := &run[int, tp]{sp: &spiller[tp]{cache: c}, win: &window[int, tp]{}}
	o.sp.max.Store(64 * mib)
	o.sp.live.Store(48 * mib)
	for range 3 {
		o.spillRefuses()
	}
	behind, waiting := c.Behind()
	if w := o.win.st; w.Evicted != 2 || behind != 32*mib || waiting != 16*mib || w.PeakBehindBytes != 32*mib {
		t.Fatalf("evicted %d certificates, behind %d, waiting %d, peak behind %d; want 2, 32 MiB, 16 MiB, 32 MiB",
			w.Evicted, behind, waiting, w.PeakBehindBytes)
	}
	// Full, the gate still samples the spill behind the output.
	o.sp.full.Store(true)
	c.drainedFile(&Cert{certified: true, charged: 8 * mib})
	if !o.spillRefuses() || o.win.st.PeakBehindBytes != 40*mib {
		t.Fatalf("full: peak behind %d, want 40 MiB", o.win.st.PeakBehindBytes)
	}
}
