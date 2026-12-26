// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package keyrange

import (
	"context"
	"fmt"
	"runtime"
	"sync"
	"testing"
	"time"
)

// TestDecisionMutexCounters: the decision mutex's wait and longest hold
// move under contention (the scale gate's "decision-mutex wait"): one
// goroutine holds it while four others ask for it, and the summed wait, in
// Contention and in the counter table (mutex.wait_ns, mutex.max_hold_ns), is
// all four's; a real listing also records them. Before, nothing recorded
// either.
func TestDecisionMutexCounters(t *testing.T) {
	p, err := New(Options{Workers: 4}, Description[Object]{Target: "test", Listing: Listing}, fetchFrom(newSorted(keysN(3000), false, 1)))
	if err != nil {
		t.Fatal(err)
	}
	p.lock()
	before, _ := p.Contention()
	var wg, asking sync.WaitGroup
	var asked time.Duration // the four's waits, each timed around its lock
	for range 4 {
		asking.Add(1)
		wg.Go(func() {
			start := time.Now()
			asking.Done()
			p.lock()
			asked += time.Since(start)
			p.unlock()
		})
	}
	asking.Wait()
	// Each of the four waits all of the hold, less what passes between its
	// own clock readings and the lock's. The hold is long (spun, not slept):
	// those moments sum to less than it, and a wait left out does not.
	const hold = 100 * time.Millisecond
	for from := time.Now(); time.Since(from) < hold; {
		runtime.Gosched()
	}
	p.unlock()
	wg.Wait()
	wait, maxHold := p.Contention()
	wait -= before
	if wait > asked || wait <= asked-hold || maxHold < hold {
		t.Fatalf("wait %s, max hold %s; four waited %s in all for a hold of %s", wait, maxHold, asked, hold)
	}
	st := p.Stats() // takes the mutex itself: the counters can only have grown
	if time.Duration(st.Get(cMutexWait)) < wait || time.Duration(st.Get(cMutexMaxHold)) < maxHold {
		t.Fatalf("counters %d %d, Contention %s %s", st.Get(cMutexWait), st.Get(cMutexMaxHold), wait, maxHold)
	}
	// A listing takes it on every page: the hold counter moves on its own.
	q, err := New(Options{Workers: 4}, Description[Object]{Target: "test", Listing: Listing}, fetchFrom(newSorted(keysN(3000), false, 1)))
	if err != nil {
		t.Fatal(err)
	}
	if err := q.expandRange(context.Background(), Range{open: true}, &direct{&collect{}}); err != nil {
		t.Fatal(err)
	}
	if _, h := q.Contention(); h <= 0 && runtime.GOOS != "windows" { // Windows' clock ticks about every 0.5 ms: a short hold reads 0
		t.Fatalf("a listing recorded no hold: %s", h)
	}
}

func keysN(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%06d", i)
	}
	return keys
}
