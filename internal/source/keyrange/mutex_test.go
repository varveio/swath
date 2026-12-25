// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package keyrange

import (
	"context"
	"fmt"
	"runtime"
	"strings"
	"sync"
	"testing"
	"time"
)

// TestDecisionMutexCounters: the decision mutex's wait and longest hold
// move under contention (the scale gate's "decision-mutex wait"): one
// goroutine holds it while four others are blocked on it, so the summed
// wait is at least four times, and the longest hold at least once, the time
// since the last of them blocked, in Contention and in the counter table
// (mutex.wait_ns, mutex.max_hold_ns); a real listing also records them.
// Before, nothing recorded either.
func TestDecisionMutexCounters(t *testing.T) {
	p, err := New(Options{Workers: 4}, Description[Object]{Target: "test", Listing: Listing}, fetchFrom(newSorted(keysN(3000), false, 1)))
	if err != nil {
		t.Fatal(err)
	}
	p.lock()
	began := time.Now()
	var wg sync.WaitGroup
	for range 4 {
		wg.Go(func() {
			p.lock()
			p.unlock()
		})
	}
	for lockWaiters() < 4 {
		runtime.Gosched()
	}
	blocked := time.Now()
	for time.Since(blocked) <= 4*blocked.Sub(began) { // long enough that three waits do not sum to four
		runtime.Gosched()
	}
	hold := time.Since(blocked)
	p.unlock()
	wg.Wait()
	wait, maxHold := p.Contention()
	if wait < 4*hold || maxHold < hold {
		t.Fatalf("wait %s, max hold %s with four blocked for %s", wait, maxHold, hold)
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

// lockWaiters is how many goroutines are blocked in the engine's lock. A
// blocked sync.Mutex shows only in the goroutine's state (synctest does not
// count it as blocked).
func lockWaiters() int {
	buf := make([]byte, 1<<20)
	n := 0
	for g := range strings.SplitSeq(string(buf[:runtime.Stack(buf, true)]), "\n\n") {
		state, stack, _ := strings.Cut(g, "\n")
		if strings.Contains(state, "[sync.Mutex.Lock") && strings.Contains(stack, "]).lock(") {
			n++
		}
	}
	return n
}

func keysN(n int) []string {
	keys := make([]string, n)
	for i := range keys {
		keys[i] = fmt.Sprintf("k%06d", i)
	}
	return keys
}
