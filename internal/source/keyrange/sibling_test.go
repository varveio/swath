// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package keyrange

import (
	"context"
	"errors"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/source/objhttp"
)

// TestMalformedPageEndsItsSiblings: requests the engine joins end with the
// one whose answers never parse, though the store is busy without end for
// the others: the seed's first data page beside its delimiter requests,
// either way round, and the steps of the end check's ladder.
func TestMalformedPageEndsItsSiblings(t *testing.T) {
	defer SetRequeueBackoff(time.Microsecond, time.Microsecond)()
	exhausted := func(err error) error {
		return &objhttp.ExhaustedError{Attempts: 1, Err: objhttp.Normalize(err)}
	}
	seed := func(ctx context.Context, p *Engine[Object]) error { return p.Expand(ctx, p.Root(), &tileRec{}) }
	for _, tc := range []struct {
		name      string
		malformed func(*Query) bool
		run       func(context.Context, *Engine[Object]) error
	}{
		{"seed data page", func(q *Query) bool { return q.Delimiter == "" }, seed},
		{"seed delimiter page", func(q *Query) bool { return q.Delimiter != "" }, seed},
		{"ladder step", func(q *Query) bool { return q.Prefix == "a/" }, func(ctx context.Context, p *Engine[Object]) error {
			_, err := p.confirm(ctx, "a/1")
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
					return nil, exhausted(objhttp.ErrSyntax)
				}
				switch busy.Add(1) {
				case 1:
					close(asked)
				case 10_000: // the malformed page's end reached no one
					cancel()
				}
				return nil, exhausted(&objhttp.Failure{Class: objhttp.ClassThrottle, Status: 503, Transient: true, Cause: errors.New("busy")})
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
