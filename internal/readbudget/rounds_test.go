// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package readbudget_test

import (
	"context"
	"net/http"
	"sync"
	"testing"
	"testing/synctest"

	"github.com/aws/aws-sdk-go-v2/aws"
	awss3 "github.com/aws/aws-sdk-go-v2/service/s3"
	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/source/objhttp/objhttptest"
	"github.com/varveio/swath/objfile"
	objs3 "github.com/varveio/swath/objfile/s3"
	"github.com/varveio/swath/objfile/s3/s3fake"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/reader/view"
)

// turnstile holds every request to h until the next round: a round is all the
// requests in flight once nothing goes on without an answer.
type turnstile struct {
	h        http.Handler
	mu       sync.Mutex
	gate     chan struct{} // closed when the round is answered
	waiting  int
	requests int
}

func (s *turnstile) ServeHTTP(w http.ResponseWriter, r *http.Request) {
	s.mu.Lock()
	gate := s.gate
	s.waiting++
	s.requests++
	s.mu.Unlock()
	select {
	case <-gate:
		s.h.ServeHTTP(w, r)
	case <-r.Context().Done():
	}
}

// rounds runs op in a synctest bubble and returns the rounds its requests
// took.
func (s *turnstile) rounds(op func()) int {
	go op()
	for n := 0; ; n++ {
		synctest.Wait()
		s.mu.Lock()
		if s.waiting == 0 {
			s.mu.Unlock()
			return n
		}
		close(s.gate)
		s.gate, s.waiting = make(chan struct{}), 0
		s.mu.Unlock()
	}
}

// oneByOne hides that an Opener's Objects are ConcurrentPinners, so that each
// is read one request at a time until it is pinned.
type oneByOne struct{ objfile.Opener }

func (o oneByOne) ReadObject(ctx context.Context, name string, limit int64) ([]byte, string, error) {
	return objfile.ReadObject(ctx, o.Opener, name, limit)
}

func (o oneByOne) OpenSized(ctx context.Context, name string, size int64) (objfile.Object, error) {
	f, err := o.Opener.OpenSized(ctx, name, size)
	return struct{ objfile.Object }{f}, err
}

// TestSummarizeRounds pins the requests and rounds of a cold Summarize: a
// part's head and tail go in one round.
func TestSummarizeRounds(t *testing.T) {
	if testing.Short() {
		t.Skip("writes a 1.6-million-object fixture")
	}
	dir := fixture(t, largeGeo)
	fake := s3fake.New("budget")
	upload(t, dir, func(n string, b []byte) { fake.Put(n, b) })
	// Of the four parts, 11 MB each and past the tail read, every one costs
	// the round fewer.
	for name, want := range map[string]int{"one at a time until pinned": 12, "together": 8} {
		t.Run(name, func(t *testing.T) {
			synctest.Test(t, func(t *testing.T) {
				ts := &turnstile{h: fake, gate: make(chan struct{})}
				o := objfile.Root(objs3.New(awss3.New(awss3.Options{BaseEndpoint: aws.String("http://store.invalid"), UsePathStyle: true, Region: "us-east-1",
					Credentials: aws.NewCredentialsCache(staticCreds{}), HTTPClient: objhttptest.InMemory(ts.ServeHTTP)}), "budget"), "ds")
				if name != "together" {
					o = oneByOne{o}
				}
				var sums []listing.TargetSummary
				var err error
				rounds := ts.rounds(func() {
					var d *reader.Dataset
					if d, err = reader.Open(t.Context(), stack(o, true), seekparquet.OpenOptions{}); err != nil {
						return
					}
					defer d.Close()
					var inv *view.Inventory
					if inv, err = view.Open(d); err == nil {
						sums, _, err = inv.Summarize(t.Context(), []listing.Target{{Subtree: true}}, listing.SummaryOptions{Workers: 4})
					}
				})
				mustDo(t, err)
				if rounds != want || ts.requests != 18 || sums[0].Entries != int64(len(largeGeo.keys())) {
					t.Errorf("%d requests in %d rounds, %d entries; want 18 in %d", ts.requests, rounds, sums[0].Entries, want)
				}
			})
		})
	}
}
