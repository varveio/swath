// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package keyrange

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/varveio/swath/internal/source/objhttp"
)

// TestMalformedPageEndsItsSiblings: requests the engine joins end with the
// one whose answers never parse, though the store is busy without end for
// the others: the seed's first data page beside its delimiter requests,
// either way round, and the steps of the end check's ladder.
func TestMalformedPageEndsItsSiblings(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	seed := func(ctx context.Context, p *Engine[Object]) error { return p.Expand(ctx, p.Root(), &tileRec{}) }
	for _, tc := range []struct {
		name      string
		malformed func(*Query) bool
		run       func(context.Context, *Engine[Object]) error
	}{
		{"seed data page", func(q *Query) bool { return q.Delimiter == "" }, seed},
		{"seed delimiter page", func(q *Query) bool { return q.Delimiter != "" }, seed},
		{"ladder step", func(q *Query) bool { return q.Prefix == "a/" }, func(ctx context.Context, p *Engine[Object]) error {
			_, err := p.confirm(ctx, 0, "a/1")
			return err
		}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			ctx, cancel := context.WithCancel(t.Context())
			defer cancel()
			var busy atomic.Int64
			asked := make(chan struct{}) // closed once the sibling is asked
			fetch := func(ctx context.Context, q *Query) (*Page[Object], error) {
				if tc.malformed(q) {
					<-asked
					return nil, exhaustedBy(objhttp.ErrSyntax)
				}
				switch busy.Add(1) {
				case 1:
					close(asked)
				case 10_000: // the malformed page's end reached no one
					cancel()
				}
				return nil, exhaustedBy(errBusy)
			}
			p, err := New(Options{Seed: true, SeedFirstPage: true, Workers: 8}, Description[Object]{Target: "test", Listing: Listing, Unbounded: true, Requeue: objhttp.Requeue}, fetch)
			if err != nil {
				t.Fatal(err)
			}
			if err := tc.run(ctx, p); !errors.Is(err, objhttp.ErrSyntax) || errors.Is(err, context.Canceled) || ctx.Err() != nil {
				t.Fatalf("%v after %d busy answers, want the malformed page's failure alone", err, busy.Load())
			}
		})
	}
}

// TestSeedFailureOutlastsBusyPage: a delimiter page that never parses is the
// seed's failure also when it cancels the data page between that page's busy
// answer and its next request.
func TestSeedFailureOutlastsBusyPage(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		var data context.Context // the data page's
		fetch := func(ctx context.Context, q *Query) (*Page[Object], error) {
			if q.Delimiter != "" {
				return nil, exhaustedBy(objhttp.ErrSyntax)
			}
			data = ctx
			return nil, exhaustedBy(errBusy)
		}
		requeue := func(err error) bool {
			if errors.Is(err, errBusy) {
				<-data.Done()
			}
			return objhttp.Requeue(err)
		}
		p, err := New(Options{Seed: true, SeedFirstPage: true, Workers: 8}, Description[Object]{Target: "test", Listing: Listing, Requeue: requeue}, fetch)
		if err != nil {
			t.Fatal(err)
		}
		if err := p.Expand(t.Context(), p.Root(), &tileRec{}); !errors.Is(err, objhttp.ErrSyntax) {
			t.Fatalf("%v, want the malformed page's failure", err)
		}
	})
}

// errBusy is a store's 503.
var errBusy = &objhttp.Failure{Class: objhttp.ClassThrottle, Status: 503, Transient: true, Cause: errors.New("busy")}

// exhaustedBy is the failure of a request whose attempts all ended in err.
func exhaustedBy(err error) error {
	return &objhttp.ExhaustedError{Attempts: 1, Err: objhttp.Normalize(err)}
}
