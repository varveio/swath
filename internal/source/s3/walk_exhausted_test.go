// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/reader/listing"
)

// discard is a live.Sink that keeps nothing.
type discard struct{}

func (discard) Entries(context.Context, []listing.Entry) error { return nil }
func (discard) Unread(listing.Unread)                          {}

// TestWalkFailsWhenRetriesAreExhausted (#716): a live walk against an
// endpoint that stops answering ends once its page's client retries are
// exhausted, with listing.ErrUnavailable naming the attempt timeout, and
// never asks the page again; before, the engine requeued the page for as
// long as the walk's context lived, so a caller without a deadline waited
// forever. The endpoint holds every request until the client's own
// attempt timeout cancels it; the test's deadline only bounds a walk that
// does not end.
func TestWalkFailsWhenRetriesAreExhausted(t *testing.T) {
	s3test.NoCredentials(t)
	const attempts = 2
	for _, workers := range []int{1, 0} {
		var held atomic.Int64
		ep := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			held.Add(1)
			<-r.Context().Done() // silent until the client gives up on the attempt
		}))
		cl, err := client.New(context.Background(), client.Config{Endpoint: ep, PathStyle: true, Anonymous: true, Region: "us-east-1",
			RequestTimeout: 50 * time.Millisecond,
			Retry:          objhttp.Retry{MaxAttempts: attempts, BaseBackoff: time.Millisecond, MaxBackoff: time.Millisecond}})
		if err != nil {
			t.Fatal(err)
		}
		l := &Live{bucket: "bkt", client: cl, location: "test"}

		ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second)
		err = l.Walk(ctx, live.Walk{Prefix: []byte("a/"), Workers: workers}, discard{})
		bounded := ctx.Err() != nil
		cancel()
		var ex *objhttp.ExhaustedError
		switch {
		case bounded:
			t.Fatalf("workers %d: the walk ran until the test's deadline (%v) after %d attempts", workers, err, held.Load())
		case !errors.Is(err, listing.ErrUnavailable) || !errors.Is(err, objhttp.ErrTimeout) || !errors.As(err, &ex) || ex.Attempts != attempts:
			t.Fatalf("workers %d: %v, want ErrUnavailable: the attempt timeout after %d attempts", workers, err, attempts)
		case held.Load() != attempts:
			t.Fatalf("workers %d: the endpoint held %d requests, want %d: the exhausted page was asked again", workers, held.Load(), attempts)
		}
	}
}

// TestWalkRequeuesExhaustedWhenAsked: with RequeueExhausted a page whose
// client retries are spent is asked again, after the requeue backoff,
// until ctx ends, as before #716: the endpoint answers the first round of
// attempts busy (503 SlowDown) and then serves the bucket, and the walk
// lists every key. Without it the same endpoint ends the walk unavailable
// after one round (the default, unchanged).
func TestWalkRequeuesExhaustedWhenAsked(t *testing.T) {
	s3test.NoCredentials(t)
	defer keyrange.SetRequeueBackoff(time.Millisecond, time.Millisecond)()
	const attempts = 2
	keys := s3test.Keys(5, 2)
	for _, requeue := range []bool{false, true} {
		for _, workers := range []int{1, 0} {
			var calls atomic.Int64
			bucket := s3test.Handler(s3test.Backend(t, keys))
			ep := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) <= attempts {
					w.WriteHeader(http.StatusServiceUnavailable)
					fmt.Fprint(w, `<Error><Code>SlowDown</Code><Message>busy</Message></Error>`)
					return
				}
				bucket.ServeHTTP(w, r)
			}))
			cl, err := client.New(context.Background(), client.Config{Endpoint: ep, PathStyle: true, Anonymous: true, Region: "us-east-1",
				Retry: objhttp.Retry{MaxAttempts: attempts, BaseBackoff: time.Millisecond, MaxBackoff: time.Millisecond}})
			if err != nil {
				t.Fatal(err)
			}
			l := &Live{bucket: s3test.Name, client: cl, location: "test"}

			var listed counting
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second) // bounds a walk that does not end
			err = l.Walk(ctx, live.Walk{Workers: workers, RequeueExhausted: requeue}, &listed)
			cancel()
			switch {
			case !requeue && (!errors.Is(err, listing.ErrUnavailable) || calls.Load() != attempts):
				t.Fatalf("workers %d, default: %v after %d requests, want ErrUnavailable after %d", workers, err, calls.Load(), attempts)
			case requeue && (err != nil || listed.n.Load() != int64(len(keys)) || calls.Load() <= attempts):
				t.Fatalf("workers %d, RequeueExhausted: %v, %d of %d keys after %d requests, want every key after the exhausted page was asked again",
					workers, err, listed.n.Load(), len(keys), calls.Load())
			}
		}
	}
}

// TestWalkEndsOnMalformedPage: a page that does not parse ends the walk
// unavailable once the client's retries are spent, or with
// RequeueExhausted once they are spent three times.
func TestWalkEndsOnMalformedPage(t *testing.T) {
	s3test.NoCredentials(t)
	defer keyrange.SetRequeueBackoff(time.Millisecond, time.Millisecond)()
	const attempts = 2
	for requeue, want := range map[bool]int64{false: attempts, true: 3 * attempts} {
		var calls atomic.Int64
		bucket := s3test.Handler(s3test.Backend(t, s3test.Keys(5, 2)))
		ep := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			if calls.Add(1) <= want {
				fmt.Fprint(w, `<ListBucketResult><Contents>`)
				return
			}
			bucket.ServeHTTP(w, r)
		}))
		cl, err := client.New(t.Context(), client.Config{Endpoint: ep, PathStyle: true, Anonymous: true, Region: "us-east-1",
			Retry: objhttp.Retry{MaxAttempts: attempts, BaseBackoff: time.Millisecond, MaxBackoff: time.Millisecond}})
		if err != nil {
			t.Fatal(err)
		}
		l := &Live{bucket: s3test.Name, client: cl, location: "test"}
		err = l.Walk(t.Context(), live.Walk{Workers: 1, RequeueExhausted: requeue}, discard{})
		if !errors.Is(err, listing.ErrUnavailable) || !errors.Is(err, objhttp.ErrSyntax) || calls.Load() != want {
			t.Errorf("RequeueExhausted %v: %v after %d requests, want the malformed page's failure, unavailable, after %d", requeue, err, calls.Load(), want)
		}
	}
}

// counting is a live.Sink that counts the entries it takes.
type counting struct{ n atomic.Int64 }

func (c *counting) Entries(_ context.Context, e []listing.Entry) error {
	c.n.Add(int64(len(e)))
	return nil
}

func (*counting) Unread(listing.Unread) {}
