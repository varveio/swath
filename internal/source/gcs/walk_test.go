// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcs

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/source/gcs/client"
	"github.com/varveio/swath/internal/source/gcs/gcstest"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/reader/listing"
)

// TestWalkRequeuesExhaustedWhenAsked: by default a live walk whose page's
// client retries are spent ends unavailable after one round of attempts
// (#716); with RequeueExhausted the page is asked again, after the
// requeue backoff, until ctx ends, as before #716. The endpoint answers
// the first round of attempts busy (503 backendError) and then serves the
// bucket.
func TestWalkRequeuesExhaustedWhenAsked(t *testing.T) {
	defer keyrange.SetRequeueBackoff(time.Millisecond, time.Millisecond)()
	const attempts = 2
	keys := []string{"a", "a/x", "b", "c/d", "e"}
	for _, requeue := range []bool{false, true} {
		for _, workers := range []int{1, 0} {
			var calls atomic.Int64
			bucket := gcstest.NewStrict(keys)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				if calls.Add(1) <= attempts {
					w.Header().Set("Content-Type", "application/json")
					w.WriteHeader(http.StatusServiceUnavailable)
					fmt.Fprint(w, `{"error":{"code":503,"message":"busy","errors":[{"reason":"backendError"}]}}`)
					return
				}
				bucket.ServeHTTP(w, r)
			}))
			t.Cleanup(srv.Close)
			cl, err := client.New(context.Background(), client.Config{Endpoint: srv.URL + gcstest.Path, Anonymous: true,
				Retry: objhttp.Retry{MaxAttempts: attempts, BaseBackoff: time.Millisecond, MaxBackoff: time.Millisecond}})
			if err != nil {
				t.Fatal(err)
			}
			l := &Live{bucket: "bkt", client: cl, location: "test"}

			var listed atomic.Int64
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second) // bounds a walk that does not end
			err = l.Walk(ctx, live.Walk{Workers: workers, RequeueExhausted: requeue}, counting{&listed})
			cancel()
			switch {
			case !requeue && (!errors.Is(err, listing.ErrUnavailable) || calls.Load() != attempts):
				t.Fatalf("workers %d, default: %v after %d requests, want ErrUnavailable after %d", workers, err, calls.Load(), attempts)
			case requeue && (err != nil || listed.Load() != int64(len(keys)) || calls.Load() <= attempts):
				t.Fatalf("workers %d, RequeueExhausted: %v, %d of %d keys after %d requests, want every key after the exhausted page was asked again",
					workers, err, listed.Load(), len(keys), calls.Load())
			}
		}
	}
}

// counting is a live.Sink that counts the entries it takes into n.
type counting struct{ n *atomic.Int64 }

func (c counting) Entries(_ context.Context, e []listing.Entry) error {
	c.n.Add(int64(len(e)))
	return nil
}

func (counting) Unread(listing.Unread) {}
