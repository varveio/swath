// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package readbudget_test

import (
	"context"
	"net/http"
	"net/http/httptest"
	"reflect"
	"sync"
	"testing"
	"testing/synctest"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/reader/view"
)

// cost is what an operation asked of a store: its requests, the bytes of
// their answers' bodies, and the rounds they took, a round being all the
// requests in flight once nothing goes on without an answer.
type cost struct {
	requests, rounds int
	bytes            int64
}

// turnstile is a handler's transport, without a network, that holds every
// request until the next round.
type turnstile struct {
	h     http.Handler
	mu    sync.Mutex
	gate  chan struct{}
	round int // requests waiting for gate
	cost  cost
}

func (s *turnstile) RoundTrip(r *http.Request) (*http.Response, error) {
	s.mu.Lock()
	gate := s.gate
	s.round++
	s.cost.requests++
	s.mu.Unlock()
	select {
	case <-gate:
	case <-r.Context().Done():
		return nil, r.Context().Err()
	}
	w, in := httptest.NewRecorder(), r.Clone(r.Context())
	in.Header = http.Header{} // canonical names, as a server parses them
	for name, values := range r.Header {
		in.Header[http.CanonicalHeaderKey(name)] = values
	}
	s.h.ServeHTTP(w, in)
	s.mu.Lock()
	s.cost.bytes += int64(w.Body.Len())
	s.mu.Unlock()
	res := w.Result()
	res.Request = r
	return res, nil
}

// answer answers the requests waiting, and reports whether there were any.
func (s *turnstile) answer() bool {
	s.mu.Lock()
	defer s.mu.Unlock()
	if s.round == 0 {
		return false
	}
	s.round = 0
	s.cost.rounds++
	close(s.gate)
	s.gate = make(chan struct{})
	return true
}

// measured is what op costs, in a synctest bubble.
func (s *turnstile) measured(op func()) cost {
	s.mu.Lock()
	s.cost = cost{}
	s.mu.Unlock()
	done := make(chan struct{})
	go func() {
		defer close(done)
		op()
	}()
	for {
		synctest.Wait()
		if !s.answer() {
			break
		}
	}
	<-done
	s.mu.Lock()
	defer s.mu.Unlock()
	return s.cost
}

// oneByOne hides that the Objects of an Opener can prove concurrent first
// reads (objfile.ConcurrentPinner), so that each is read one request at a
// time until it is pinned.
type oneByOne struct{ objfile.Opener }

func (o oneByOne) Open(ctx context.Context, name string) (objfile.Object, error) {
	f, err := o.Opener.Open(ctx, name)
	return struct{ objfile.Object }{f}, err
}

func (o oneByOne) ReadObject(ctx context.Context, name string, limit int64) ([]byte, string, error) {
	return objfile.ReadObject(ctx, o.Opener, name, limit)
}

func (o oneByOne) OpenSized(ctx context.Context, name string, size int64) (objfile.Object, error) {
	f, err := o.Opener.OpenSized(ctx, name, size)
	return struct{ objfile.Object }{f}, err
}

// TestSummarizeRounds pins the requests, rounds and bytes of a cold
// Summarize over every store: a part's head and tail go in one round, and
// a count that skips the key check reads no key page for it and gives the
// same totals.
func TestSummarizeRounds(t *testing.T) {
	if testing.Short() {
		t.Skip("writes a 1.6-million-object fixture")
	}
	g := largeGeo
	dir := fixture(t, g)
	targets := []listing.Target{{Subtree: true}, {Key: []byte(g.tenant(g.browse)), Subtree: true}}
	for i, name := range []string{"s3", "gcs", "azure"} {
		t.Run(name, func(t *testing.T) {
			var costs [3]cost
			var sums [3][]listing.TargetSummary
			for j, c := range []struct{ serial, skip bool }{{serial: true}, {}, {skip: true}} {
				synctest.Test(t, func(t *testing.T) {
					var turnstiles []*turnstile
					s := storesOver(t, dir, func(_ *testing.T, h http.Handler) (string, *http.Client) {
						ts := &turnstile{h: h, gate: make(chan struct{})}
						turnstiles = append(turnstiles, ts)
						return "http://store.invalid", &http.Client{Transport: ts}
					})[i]
					o := s.opener
					if c.serial {
						o = oneByOne{o}
					}
					var err error
					costs[j] = turnstiles[i].measured(func() {
						var d *reader.Dataset
						d, err = reader.Open(t.Context(), stack(o, true), seekparquet.OpenOptions{})
						if err != nil {
							return
						}
						defer d.Close()
						var inv *view.Inventory
						if inv, err = view.Open(d); err == nil {
							sums[j], _, err = inv.Summarize(t.Context(), targets, listing.SummaryOptions{Workers: 4, TrustKeyOrder: c.skip})
						}
					})
					mustDo(t, err)
				})
			}
			serial, checked, skipped := costs[0], costs[1], costs[2]
			// Of the four parts, 11 MB each and past the tail read, every one
			// costs the round fewer.
			for _, c := range []struct {
				name             string
				got              cost
				requests, rounds int
			}{{"one request at a time until pinned", serial, 22, 16}, {"checked", checked, 22, 12}, {"keys not checked", skipped, 22, 12}} {
				if c.got.requests != c.requests || c.got.rounds != c.rounds {
					t.Errorf("%s: %+v, want %d requests in %d rounds", c.name, c.got, c.requests, c.rounds)
				}
			}
			if checked.bytes != serial.bytes || skipped.bytes >= checked.bytes {
				t.Errorf("%d bytes, %d one at a time and %d without the key check; want the same, then fewer", checked.bytes, serial.bytes, skipped.bytes)
			}
			t.Logf("one request at a time until pinned %+v; checked %+v; keys not checked %+v", serial, checked, skipped)
			if sums[0][0].Entries != int64(len(g.keys())) || sums[0][1].Entries != int64(g.browseRows()) {
				t.Fatalf("%d and %d entries", sums[0][0].Entries, sums[0][1].Entries)
			}
			if !reflect.DeepEqual(sums[1], sums[0]) || !reflect.DeepEqual(sums[2], sums[0]) {
				t.Errorf("the summaries differ: %+v, %+v, %+v", sums[0], sums[1], sums[2])
			}
		})
	}
}
