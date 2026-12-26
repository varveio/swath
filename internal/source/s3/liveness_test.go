// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
)

// flaky fails its first n calls with err, then serves the stub.
type flaky struct {
	stub
	n   atomic.Int64
	err error
}

func (f *flaky) ListObjectsV2(ctx context.Context, in *client.ListInput) (*client.Page, error) {
	if f.n.Add(-1) >= 0 {
		return nil, f.err
	}
	return f.stub.ListObjectsV2(ctx, in)
}

// TestRetryExhaustionNeverFailsTheRun: a page whose client retries are
// exhausted on a transient failure is asked again after a backoff, until
// it succeeds; a permanent failure stops the run at once.
func TestRetryExhaustionNeverFailsTheRun(t *testing.T) {
	defer keyrange.SetRequeueBackoff(time.Millisecond, 4*time.Millisecond)()
	page := &client.Page{Contents: []client.Object{{Key: "a"}, {Key: "b"}}}
	exhausted := &objhttp.ExhaustedError{Attempts: 9, Err: objhttp.Normalize(&client.Error{Status: 503, Code: "SlowDown"})}
	f := &flaky{stub: stub{pages: []*client.Page{page}}, err: exhausted}
	f.n.Store(5)
	rows, st := list(t, Options{Bucket: "b", Client: f, Policy: keyrange.Policy{Sequential: true}}, 1)
	if len(rows) != 2 || st.Counters.Value("requeues") != 5 {
		t.Fatalf("%d rows, %d requeues", len(rows), st.Counters.Value("requeues"))
	}
	denied := &flaky{stub: stub{pages: []*client.Page{page}}, err: &client.Error{Status: 403, Code: "AccessDenied"}}
	denied.n.Store(1)
	p, err := New(context.Background(), Options{Bucket: "b", Client: denied, Policy: keyrange.Policy{Sequential: true}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = order.Run[Range, Object](context.Background(), p, &collect{}, &Schema, order.Options{Workers: 1, Budget: 1 << 20})
	if objhttp.Classify(err) != objhttp.ClassAccessDenied {
		t.Fatalf("access denied: %v (%s)", err, objhttp.Classify(err))
	}
}

// malformedPages is stub with every page's requests failing rounds times
// first on an answer that does not parse.
type malformedPages struct {
	stub
	rounds int
	asked  map[string]int // by continuation token
}

func (m *malformedPages) ListObjectsV2(ctx context.Context, in *client.ListInput) (*client.Page, error) {
	if m.asked[in.ContinuationToken]++; m.asked[in.ContinuationToken] <= m.rounds {
		return nil, &objhttp.ExhaustedError{Attempts: 9, Err: objhttp.Normalize(objhttp.ErrSyntax)}
	}
	return m.stub.ListObjectsV2(ctx, in)
}

// TestMalformedRoundsPerPage: the rounds of malformed answers that end a
// listing are one page's: a run of empty pages, followed as one request of
// the engine's, starts the count again at each.
func TestMalformedRoundsPerPage(t *testing.T) {
	defer keyrange.SetRequeueBackoff(time.Millisecond, time.Millisecond)()
	m := &malformedPages{rounds: 4, asked: map[string]int{}, stub: stub{pages: []*client.Page{{}, {}, {Contents: []client.Object{{Key: "a"}}}}}}
	rows, st := list(t, Options{Bucket: "b", Client: m, Policy: keyrange.Policy{Sequential: true}}, 1)
	if len(rows) != 1 || st.Counters.Value("requeues") != 12 {
		t.Fatalf("%d rows, %d requeues, want 1 and four for each of three pages", len(rows), st.Counters.Value("requeues"))
	}
}
