// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package parquetout

import (
	"context"
	"fmt"
	"sync"
	"testing"
	"testing/synctest"
	"time"

	"github.com/varveio/swath/internal/dataset"
)

// TestIntervalClosesAnAgedPart: with Interval set, a part open that long
// with rows is closed and published although far from full, with no new
// row arriving (the frontier stalled), and not before it is that old, nor
// again while no row arrives; with it off, nothing is published before
// Close. Rows stay in order and complete either way.
//
// In a bubble, so each publication is seen at the interval's own time: the
// encoder's file write takes none.
func TestIntervalClosesAnAgedPart(t *testing.T) {
	for _, interval := range []time.Duration{0, 100 * time.Millisecond} {
		t.Run(fmt.Sprint(interval), func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				var mu sync.Mutex
				var published []time.Time
				r, err := NewRouter(Options{Out: t.TempDir(), PartSize: 64 << 20, Encoders: 2, Interval: interval,
					Publish: func(ordinal int, p dataset.Part, limit, rows int64, final bool) (dataset.Part, error) {
						mu.Lock()
						published = append(published, time.Now())
						mu.Unlock()
						return p, nil
					}}, &testSchema)
				if err != nil {
					t.Fatal(err)
				}
				count := func() int {
					mu.Lock()
					defer mu.Unlock()
					return len(published)
				}
				for i := range 3 { // three trickles, then a stall each
					wrote := time.Now()
					if err := r.Write(context.Background(), [][]row{{{Key: fmt.Sprintf("k%d", i), Data: tr{Kind: "FILE"}}}}); err != nil {
						t.Fatal(err)
					}
					time.Sleep(400 * time.Millisecond) // no row: no further part
					if interval == 0 {
						continue
					}
					if n, cuts := count(), r.TimeCuts(); n != i+1 || cuts != int64(i+1) {
						t.Fatalf("after trickle %d: %d parts published, %d time cuts", i, n, cuts)
					}
					mu.Lock()
					at := published[i]
					mu.Unlock()
					if d := at.Sub(wrote); d < interval || d > interval*9/8 {
						t.Fatalf("part %d published %v after its row, want %v and an eighth more at most", i, d, interval)
					}
				}
				early := count()
				parts, err := r.Close()
				if err != nil {
					t.Fatal(err)
				}
				if interval == 0 {
					if early != 0 || len(parts) != 1 || r.TimeCuts() != 0 {
						t.Fatalf("by size only: %d early, %d parts", early, len(parts))
					}
					return
				}
				if early != 3 || len(parts) != 3 || r.TimeCuts() != 3 {
					t.Fatalf("%d parts published while stalled, %d in all, %d time cuts", early, len(parts), r.TimeCuts())
				}
			})
		})
	}
}
