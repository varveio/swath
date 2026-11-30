// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package order

import (
	"math"
	"sync/atomic"
	"time"

	"github.com/varveio/swath/internal/source"
)

// The frontier window (docs/internals/ordering.md, "The frontier window").
// A provider whose root is a plan (source.Planning: a counted prior's
// tiles) has its tiles admitted one at a time, in key order, while the
// rows ahead of the output stay within the window; the root itself is
// never expanded. Each admitted tile holds a credit: the rows the prior
// expects in it (est) and the rows its ranges have received and the
// drainer has not yet handed to the sink (held). Its charge is the larger
// of the two until it is released: closed by the drainer (every range in
// it drained) with nothing held. A worker with nothing queued admits the
// next tile when the charges, with the tile's expected rows, fit the
// window's rows, live spill less the drained certificates waiting for K
// is at most half its cap, no frame was refused, and no admitted tile
// has grown to growthFactor times its expectation; otherwise it waits at
// the window, holding no range. The drainer, having drained every admitted
// tile, admits one regardless (forced), so a window smaller than a tile
// still lists; the refusal it overrode binds the window as a worker's does.
// The window is an admission heuristic, not a storage bound: a tile already
// listing keeps listing whatever it holds.

// growthFactor is how far past its expected rows a tile's held rows go
// before it counts as grown: no tile is admitted while a grown one is held.
const growthFactor = 4

// spillRowBytes is a spilled row's bytes before the run has spilled any,
// when the prior gives none: about a plain frame's row (delta frames
// measure 18 to 49 bytes a row, plain ones 67).
const spillRowBytes = 64

// What bound the window's rows (WindowStats.BoundBy).
const (
	WindowSpillCap = "spill_cap" // half the spill cap over a spilled row's bytes, with what the budget holds
	WindowBudget   = "budget"    // spill off: what the budget holds
	WindowTarget   = "rows"      // the target, windowTarget rows, under the spill cap's
	WindowSet      = "set"       // the plan's set rows (swath diag list --seed-from-window-rows), under the spill cap's
	WindowRows     = "rows"      // a refusal: the charges and the tile past the window's rows
	WindowSpill    = "spill"     // a refusal: live spill less the drained certificates past half its cap, or a frame refused
	WindowGrowth   = "growth"    // a refusal: a held tile grown past growthFactor
)

// Why a worker held at the window was woken, on the paths that engage only
// with durable spill (WindowStats.Wakes): without a cache no certificate
// lies behind the output, and the window wakes as it always did.
const (
	WakeSpill          = WindowSpill        // spill refused a tile and no longer refuses (roomCheck)
	WakeReadAhead      = "read_ahead"       // frames planned for the read-ahead, one per read it can start
	WakeReadAheadShare = "read_ahead_share" // the read-ahead back under half its memory share, one per read
)

// WindowStats is the frontier window's account (Stats.Window; nil without
// a plan).
type WindowStats struct {
	// Tiles admitted; Forced of them by the drainer past a refusal (it
	// had drained every other); Grown tiles whose held rows reached
	// growthFactor times their expectation.
	Tiles, Forced, Grown int64
	// Rows is the window's rows when it was last evaluated, BoundBy the
	// term that set it.
	Rows    int64
	BoundBy string
	// Waits are workers' waits at the window by the refusal that held
	// them (WindowRows, WindowSpill, WindowGrowth); WaitTime their time,
	// summed over workers, PeakWaiters the most at once.
	Waits       map[string]int64
	WaitTime    time.Duration
	PeakWaiters int64
	// PlanWait is the drainer's time waiting for the plan to read ahead.
	PlanWait time.Duration
	// PeakTiles is the most admitted tiles held at once; PeakCreditRows
	// the most rows they were charged (the larger of each one's expected
	// and held rows); PeakRetainedBytes the most bytes the order stage
	// held at an admission, in memory (Options.Budget's units) and on
	// disk (live spill).
	PeakTiles, PeakCreditRows, PeakRetainedBytes int64
	// SpillRows is the mean, over the admission probes the spill gate
	// refused (a forced admission's included), of the rows charged to the
	// tiles held then (0: spill never refused one). PeakBehindBytes is
	// the most live spill seen behind the output (drained durable files
	// not yet unlinked); Evicted the drained certificates the window
	// evicted (spillRefuses).
	SpillRows, PeakBehindBytes, Evicted int64
	// Wakes are the signals to the workers held at the window on the
	// paths that engage only with durable spill, by path (WakeSpill,
	// WakeReadAhead, WakeReadAheadShare).
	Wakes map[string]int64
}

// The waiters at the window wait on their own condition (run.winCond),
// woken one at a time as room comes back: a tile released wakes one per
// tile, the refused tile fitting one, a worker that admits a tile the next
// (so waking follows the room, not every step of the drainer), children
// queued one per child, spill credit one; a stop, the plan's end or
// failure all of them.

// tileCredit is an admitted tile's account.
type tileCredit struct {
	est    int64
	grow   int64        // held rows at which the tile counts as grown
	held   atomic.Int64 // rows received and not yet handed to the sink
	grown  atomic.Bool
	closed bool // the drainer closed the tile's node (mu)
}

// window is the run's frontier window (nil without a plan).
type window[R, P any] struct {
	plan  source.Planner[R]
	root  *node[R, P]
	sizes source.PlanSizes
	// tiles are the admitted tiles not yet released, in key order; est
	// their expected rows (mu); excess the rows held past their
	// expectations, grown how many are grown (atomic: emitters charge
	// rows without mu).
	tiles  []*tileCredit
	est    int64
	excess atomic.Int64
	grown  atomic.Int64
	ever   atomic.Int64 // tiles that grew (WindowStats.Grown)
	sumEst int64        // every admitted tile's expected rows, for the mean (growth's floor)
	done   bool         // the plan ended (mu)
	why    string
	bound  bool // the window refuses tiles (bind)
	// need is the expected rows of the tile the window last refused for
	// its rows (0: none since an admission): settle wakes the workers at
	// the window once that many fit (mu). spillHeld: the window refused a
	// tile for spill since; with durable spill, settle wakes one once
	// spill no longer refuses.
	need      int64
	spillHeld bool
	// spillRows and spillRefused sum the rows charged at the spill gate's
	// refusals and count them (WindowStats.SpillRows; mu).
	spillRows, spillRefused int64
	st                      WindowStats
	// units and rows: the budget units and rows measured as emitters
	// received them, the budget's bytes per row.
	units, rows atomic.Int64
}

// bind tells the plan when the window binds: from its first refusal, a
// forced admission's included, with spill on or once rows are measured, for
// the rest of the run (source.Planner's Bound: idle workers are then not
// demand for slicing the tiles admitted; mu held).
// It does not lapse at each admission, nor when the plan ends: a window
// that refused admits as tiles are written, the output sets the pace, and
// a lapse would hand every idle worker to the tiles still listing.
func (w *window[R, P]) bind(on bool) {
	if w.bound != on {
		w.bound = on
		w.plan.Bound(on)
	}
}

// tileRun is a run of rows of one tile in the drainer's pending batch.
type tileRun struct {
	t *tileCredit
	n int64
}

// charge adds d rows to t's held rows (negative: handed on).
func (w *window[R, P]) charge(t *tileCredit, d int64) {
	h := t.held.Add(d)
	old := h - d
	if dx := max(0, h-t.est) - max(0, old-t.est); dx != 0 {
		w.excess.Add(dx)
	}
	if d > 0 && old < t.grow && h >= t.grow && t.grown.CompareAndSwap(false, true) {
		w.grown.Add(1)
		w.ever.Add(1)
	}
}

// Admission outcomes (admitTile).
const (
	admitted = iota
	admitNone
	admitRefused
	admitDone
	admitFailed
)

// windowTarget is the window's rows by default: a measured starting
// point, about 250 tiles of 32 pages, enough for about 5M rows a second of
// listing at 50 ms a page while one writer takes about 1M rows a second
// (measured in docs/internals/measurements.md). An admission target, not a
// storage or recovery bound.
const windowTarget = 8_000_000

// windowRows is the window's rows and the term that set it (mu held): the
// target (windowTarget, or the plan's set rows) where it is under what the
// spill cap and the budget give, so a small disk still binds first; with
// spill off, what the budget holds alone.
func (o *run[R, P]) windowRows() (float64, string) {
	rows, by := o.storageRows()
	if o.sp == nil {
		return rows, by
	}
	target, tby := float64(o.win.sizes.WindowRows), WindowSet
	if target == 0 {
		target, tby = windowTarget, WindowTarget
	}
	if target < rows {
		return target, tby
	}
	return rows, by
}

// storageRows is what the spill cap in effect (raised as it follows the
// disk) and the row budget give the window, and the term that set it (mu
// held); spill without a cap gives no limit, and the target sets the
// window.
func (o *run[R, P]) storageRows() (float64, string) {
	w := o.win
	mem := 0.0
	if u := w.units.Load(); u > 0 {
		mem = float64(o.opt.Budget) * float64(w.rows.Load()) / float64(u)
	}
	switch {
	case o.sp == nil:
		return mem, WindowBudget
	case o.sp.max.Load() <= 0:
		return math.Inf(1), ""
	}
	beta := w.sizes.RowBytes
	if n := o.sp.rows.Load(); n > 0 {
		beta = float64(o.sp.bytes.Load()) / float64(n)
	}
	if beta <= 0 {
		beta = spillRowBytes
	}
	return float64(o.sp.max.Load())/2/beta + mem, WindowSpillCap
}

// spillRefuses is the window's spill gate (mu held): a frame refused, or
// live spill past half the cap less the drained certificates waiting for
// K. Those lie behind the output: the writer has passed them, no drain
// lowers them, and they stay on disk only for a resume until the parts
// holding their rows publish. While live spill is past half the cap they
// are evicted, oldest first, as a refused frame evicts them, so that the
// spill ahead of the output holds the window, not the spill behind it;
// until their unlinks return the credit, the window waits for it. The
// drained files already retired and not yet unlinked (behind less waiting)
// are credit on its way: only the excess past them is evicted, so repeated
// checks before the flusher's next cycle do not evict again. Without a
// durable cache nothing is behind and this is live spill past half the cap.
func (o *run[R, P]) spillRefuses() bool {
	sp, w := o.sp, o.win
	if sp == nil {
		return false
	}
	behind, waiting := sp.cache.Behind()
	w.st.PeakBehindBytes = max(w.st.PeakBehindBytes, behind)
	if sp.full.Load() {
		return true
	}
	m := sp.max.Load()
	if m <= 0 {
		return false
	}
	live := sp.live.Load()
	if over := live - m/2 - (behind - waiting); over > 0 && waiting > 0 {
		w.st.Evicted += sp.cache.trim(over)
		_, waiting = sp.cache.Behind()
	}
	return live-waiting > m/2
}

// durable reports whether the run has a durable cache: only then can
// certificates lie behind the output (mu not needed: set before the run).
func (o *run[R, P]) durable() bool {
	return o.sp != nil && o.sp.cache != nil
}

// refuses is why the window refuses a tile of e expected rows, "" when it
// admits it (mu held).
func (o *run[R, P]) refuses(e int64) string {
	w := o.win
	if w.grown.Load() > 0 {
		return WindowGrowth
	}
	if o.spillRefuses() {
		w.spillHeld = true
		w.spillRows += w.est + w.excess.Load()
		w.spillRefused++
		return WindowSpill
	}
	rows, by := o.windowRows()
	w.st.Rows, w.st.BoundBy = int64(min(rows, math.MaxInt64)), by
	if float64(w.est+w.excess.Load()+e) > rows {
		w.need = max(e, 1)
		return WindowRows
	}
	return ""
}

// admitTile takes the plan's next tile if the window admits it, or
// regardless with force: the tile becomes the root's next child and is
// queued (mu held).
func (o *run[R, P]) admitTile(force bool) (int, error) {
	w := o.win
	if w.done {
		return admitDone, nil
	}
	var e int64
	why := ""
	r, ok, done, err := w.plan.Next(func(rows int64) bool {
		e, why = rows, o.refuses(rows)
		return force || why == ""
	})
	switch {
	case err != nil:
		return admitFailed, err
	case done:
		return admitDone, nil
	}
	if why != "" && (o.sp != nil || w.rows.Load() > 0) {
		// A refusal binds, the drainer's forced past it too: who asks
		// first is scheduling. Not the empty window of a run without
		// spill before its first rows.
		w.bind(true)
	}
	switch {
	case !ok && why != "":
		w.why = why
		return admitRefused, nil
	case !ok:
		return admitNone, nil
	}
	w.st.Tiles++
	w.need, w.spillHeld = 0, false
	if why != "" {
		w.st.Forced++
	}
	w.sumEst += e
	t := &tileCredit{est: e, grow: growthFactor * max(e, w.sumEst/w.st.Tiles, 1)}
	w.tiles = append(w.tiles, t)
	w.est += e
	n := &node[R, P]{r: r, tile: t}
	u := childUnits()
	w.root.items = append(w.root.items, item[R, P]{child: n, units: u})
	o.meta += u
	o.buffered += u
	o.max = max(o.max, o.buffered)
	o.g.nodes.add(1)
	if _, ok := o.replayOf(n); !ok { // a replay range is never listed (open)
		o.open.Add(1)
	}
	o.stack = append(o.stack, n)
	w.st.PeakTiles = max(w.st.PeakTiles, int64(len(w.tiles)))
	w.st.PeakCreditRows = max(w.st.PeakCreditRows, w.est+w.excess.Load())
	held := o.buffered
	if o.sp != nil {
		held += o.sp.live.Load()
	}
	w.st.PeakRetainedBytes = max(w.st.PeakRetainedBytes, held)
	o.drain.Broadcast() // the drainer may wait on the plan
	return admitted, nil
}

// settle releases the tiles at the front that are closed with nothing
// held, and wakes the workers waiting at the window (drainer, mu held).
func (o *run[R, P]) settle() {
	w := o.win
	n := 0
	for n < len(w.tiles) && w.tiles[n].closed && w.tiles[n].held.Load() == 0 {
		t := w.tiles[n]
		w.est -= t.est
		if t.grown.Load() {
			w.grown.Add(-1)
		}
		w.tiles[n] = nil
		n++
	}
	if n > 0 {
		w.tiles = w.tiles[n:]
		for range n { // a waiter per tile's room
			o.winCond.Signal()
		}
		return
	}
	o.roomCheck()
}

// roomCheck wakes the workers the window refused for its rows once the
// refused tile fits: rows handed on, or the window grown with what the run
// measured (a row's bytes in memory or spilled); and, with durable spill,
// one refused for spill once spill no longer refuses. Once per refusal,
// not at every step: the drainer's steps (settle) and every publish ask
// (mu held), which with durable spill also evict as the spill gate does.
// Without a durable cache it is the rows check alone.
func (o *run[R, P]) roomCheck() {
	w := o.win
	durable := o.durable()
	spill := durable && o.spillRefuses()
	if o.g.windowWait.n.Load() == 0 {
		return
	}
	if w.need > 0 {
		if rows, _ := o.windowRows(); float64(w.est+w.excess.Load()+w.need) <= rows {
			w.need = 0
			o.winCond.Signal()
		}
	}
	if durable && w.spillHeld && !spill {
		w.spillHeld = false
		w.st.Wakes[WakeSpill]++
		o.winCond.Signal()
	}
}

// wakeWindow wakes a worker held at the frontier window, if any, with
// durable spill, counted under why (mu held): refused again, it reads
// spilled frames ahead of the drainer before it waits (worker).
func (o *run[R, P]) wakeWindow(why string) {
	if o.win != nil && o.durable() && o.g.windowWait.n.Load() > 0 {
		o.win.st.Wakes[why]++
		o.winCond.Signal()
	}
}

// measured adds rows received and their budget units to the window's
// measure of a row; the first measure wakes every waiter, since until then
// the window counted no memory at all (without mu).
func (o *run[R, P]) measured(units int64, rows int) {
	w := o.win
	w.units.Add(units)
	if w.rows.Add(int64(rows)) == int64(rows) {
		o.mu.Lock()
		o.winCond.Signal()
		o.mu.Unlock()
	}
}

// endPlan ends the plan root: done, no longer counted open; it reports
// whether that finished the listing (ListingDone is the caller's to call,
// without mu; mu held).
func (o *run[R, P]) endPlan() bool {
	o.win.done = true
	o.win.root.state = done
	o.work.Broadcast()
	o.winCond.Broadcast()
	o.drain.Broadcast()
	if o.open.Add(-1) == 0 && !o.stopped.Load() {
		o.listedAt = time.Now()
		return true
	}
	return false
}

// planFailed stops the run with the plan's failure, latched before
// anything is exposed as done (as a failed range is; mu held).
func (o *run[R, P]) planFailed(err error) error {
	o.cancel(err)
	o.stopped.Store(true)
	o.work.Broadcast()
	o.winCond.Broadcast()
	o.drain.Broadcast()
	return err
}

// notifyListed tells the pipeline the listing is done (without mu).
func (o *run[R, P]) notifyListed() {
	if o.opt.ListingDone != nil {
		o.opt.ListingDone()
	}
	o.listedNotified.Store(true)
	event("listing-done") // tests: every range is listed
}

// awaitPlan is the drainer at the plan root with every admitted tile
// drained: it hands on what is batched, releases the tiles, and admits the
// next tile regardless of the window, ends the plan, fails with it, or
// waits for it to read ahead (mu held).
func (o *run[R, P]) awaitPlan() error {
	if len(o.segs) > 0 {
		o.mu.Unlock()
		err := o.flush()
		o.mu.Lock()
		return err
	}
	o.settle()
	switch st, err := o.admitTile(true); st {
	case admitted:
		o.work.Signal()
		o.winCond.Signal() // a worker at the window may take it
		return nil
	case admitDone:
		if o.endPlan() {
			o.mu.Unlock()
			o.notifyListed()
			o.mu.Lock()
		}
		return nil
	case admitFailed:
		return o.planFailed(err)
	}
	o.release()
	o.win.st.PlanWait += o.waitAt(o.drain, waitPlan)
	return nil
}

// stats is the window's account (mu held, after the run).
func (w *window[R, P]) stats() *WindowStats {
	st := w.st
	st.Grown = w.ever.Load()
	if w.spillRefused > 0 {
		st.SpillRows = w.spillRows / w.spillRefused
	}
	return &st
}
