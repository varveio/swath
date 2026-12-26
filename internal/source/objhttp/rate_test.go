// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package objhttp

import (
	"context"
	"errors"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"
)

// TestRateCapsAttempts: under --request-rate R, N attempts through Do take
// at least (N-1)/R, retries included (each takes a token), from many
// callers at once; with the limiter the cap composes: no more attempts in
// flight than the permits, and still no faster than R. The time is
// synctest's, so an attempt overlaps those the cap alone lets start while
// it runs, and no others.
func TestRateCapsAttempts(t *testing.T) {
	const rate, callers, calls = 100.0, 8, 5 // 40 calls; every other call retried once: 60 attempts
	for _, limited := range []bool{false, true} {
		synctest.Test(t, func(t *testing.T) {
			var lim *Limiter
			want := int64(4)
			if limited {
				lim, want = NewLimiter(2), 2
			}
			r := NewRate(rate)
			var c Counters
			var attempts, now, most atomic.Int64
			var wg sync.WaitGroup
			start := time.Now()
			for g := range callers {
				wg.Go(func() {
					for i := range calls {
						first := true
						_, err := Do(context.Background(), Retry{MaxAttempts: 3, Limiter: lim, Rate: r, BaseBackoff: time.Microsecond, MaxBackoff: time.Microsecond}, &c,
							func(context.Context) (int, error) {
								attempts.Add(1)
								n := now.Add(1)
								defer now.Add(-1)
								for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
								}
								time.Sleep(35 * time.Millisecond) // the cap alone starts three more meanwhile
								if first && (g+i)%2 == 0 {
									first = false
									return 0, ErrTimeout // retried: a second attempt, a second token
								}
								return 0, nil
							})
						if err != nil {
							t.Error(err)
						}
					}
				})
			}
			wg.Wait()
			el, n := time.Since(start), attempts.Load()
			if n != 60 {
				t.Fatalf("%d attempts, want 60", n)
			}
			if min := time.Duration(float64(n-1) / rate * float64(time.Second)); el < min {
				t.Fatalf("limiter %v: %d attempts in %s, under the cap's %s", limited, n, el, min)
			}
			if most.Load() != want {
				t.Fatalf("limiter %v: at most %d attempts in flight, want %d", limited, most.Load(), want)
			}
			if rc := r.Counts(); rc.Waits == 0 || rc.WaitNs <= 0 {
				t.Fatalf("rate counts %+v", rc)
			}
			t.Logf("limiter %v: %d attempts in %s (cap %.0f/s), most in flight %d", limited, n, el, rate, most.Load())
		})
	}
}

// TestRateWaitCancels: a wait for a token ends with the caller's context
// and gives its token back; no cap (nil) never waits.
func TestRateWaitCancels(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRate(1) // one per second
		if err := r.Wait(t.Context()); err != nil {
			t.Fatal(err)
		}
		due := r.next // the token the cancelled wait takes, and must give back
		const patience = 50 * time.Millisecond
		ctx, cancel := context.WithTimeout(t.Context(), patience)
		defer cancel()
		t0 := time.Now()
		if err := r.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) || time.Since(t0) != patience {
			t.Fatalf("wait: %v after %s, want the context's end after %s", err, time.Since(t0), patience)
		}
		if !r.next.Equal(due) {
			t.Fatalf("the canceled token was not given back: next due %s after the one taken", r.next.Sub(due))
		}
		if NewRate(0) != nil || (*Rate)(nil).Wait(t.Context()) != nil || time.Since(t0) != patience {
			t.Fatal("no cap waited")
		}
	})
}

// TestTinyRateStillCaps: a positive rate whose interval overflows a
// time.Duration is the minimum cap, never no cap (the conversion wrapped
// to a negative interval, clamped to 1 ns: every attempt went at once). A
// wait that long still ends with its context.
func TestTinyRateStillCaps(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		r := NewRate(1e-12)
		start := time.Now()
		for range 2 {
			if err := r.Wait(t.Context()); err != nil {
				t.Fatal(err)
			}
		}
		if d := time.Since(start); d != 1000*time.Second {
			t.Fatalf("the second attempt went after %s, want the minimum cap's 1000 s", d)
		}
		const patience = 20 * time.Millisecond
		ctx, cancel := context.WithTimeout(t.Context(), patience)
		defer cancel()
		start = time.Now()
		if err := r.Wait(ctx); !errors.Is(err, context.DeadlineExceeded) || time.Since(start) != patience {
			t.Fatalf("the third attempt: %v after %s, want its context's end after %s", err, time.Since(start), patience)
		}
	})
}
