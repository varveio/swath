// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package azblob

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/source/azblob/azblobtest"
	"github.com/varveio/swath/internal/source/azblob/client"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/reader/listing"
)

// TestWalkRequeuesExhaustedWhenAsked: by default a live walk whose List
// Blobs page's client retries are spent ends unavailable after one round
// of attempts (#716); with RequeueExhausted the page is asked again, after
// the requeue backoff, until ctx ends, as before #716. In front of the
// replay, the first round of List Blobs attempts is answered busy (503
// ServerBusy); admission's calls pass, so the page path is what requeues.
func TestWalkRequeuesExhaustedWhenAsked(t *testing.T) {
	defer keyrange.SetRequeueBackoff(time.Millisecond, time.Millisecond)()
	const attempts = 2
	keys := []string{"a", "a/x", "b", "c/d", "e"}
	r := azblobtest.Serve(t, keys)
	target, err := url.Parse(base(r))
	if err != nil {
		t.Fatal(err)
	}
	for _, requeue := range []bool{false, true} {
		for _, workers := range []int{1, 0} {
			var lists atomic.Int64
			replay := httputil.NewSingleHostReverseProxy(target)
			srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, req *http.Request) {
				if req.URL.Query().Get("comp") == "list" && lists.Add(1) <= attempts {
					w.Header().Set("x-ms-error-code", "ServerBusy")
					w.WriteHeader(http.StatusServiceUnavailable)
					return
				}
				replay.ServeHTTP(w, req)
			}))
			t.Cleanup(srv.Close)
			cl, err := client.New(context.Background(), client.Config{Endpoint: srv.URL, Account: r.Account, Anonymous: true,
				Retry: objhttp.Retry{MaxAttempts: attempts, BaseBackoff: time.Millisecond, MaxBackoff: time.Millisecond}})
			if err != nil {
				t.Fatal(err)
			}
			l := &Live{account: r.Account, container: r.Container, client: cl}

			var listed atomic.Int64
			ctx, cancel := context.WithTimeout(context.Background(), 10*time.Second) // bounds a walk that does not end
			err = l.Walk(ctx, live.Walk{Workers: workers, RequeueExhausted: requeue}, counting{&listed})
			cancel()
			switch {
			case !requeue && (!errors.Is(err, listing.ErrUnavailable) || lists.Load() != attempts):
				t.Fatalf("workers %d, default: %v after %d List Blobs requests, want ErrUnavailable after %d", workers, err, lists.Load(), attempts)
			case requeue && (err != nil || listed.Load() != int64(len(keys)) || lists.Load() <= attempts):
				t.Fatalf("workers %d, RequeueExhausted: %v, %d of %d keys after %d List Blobs requests, want every key after the exhausted page was asked again",
					workers, err, listed.Load(), len(keys), lists.Load())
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
