// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source/hdfs/webhdfs"
	"github.com/varveio/swath/internal/source/hdfs/webhdfstest"
)

// TestCanceledMidWalk: a stop once part of the namespace is listed ends
// the walk with the stop, never as a complete listing of what was read
// before it (a canceled read is no vanished directory), and asks the
// NameNode nothing more.
func TestCanceledMidWalk(t *testing.T) {
	ns := webhdfstest.New(t, 1)
	for i := range 8 {
		ns.Put(fmt.Sprintf("/d%d/x", i), webhdfstest.File(1))
	}
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	var after atomic.Int64 // requests answered after the stop
	ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
		if ctx.Err() != nil {
			after.Add(1)
		}
		if r.Op == "LISTSTATUS_BATCH" && r.Path == "/d3" {
			cancel()
		}
		return nil
	}
	o, err := Open(ctx, "hdfs://emu", Options{NameNodes: ns.URLs(), HTTPClient: ns.Client(), User: "alice", Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	prepared, err := o.Bound().Prepare(bind.Env{Order: order.Options{Workers: 1, Budget: 1 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	var got rowSink
	_, err = prepared.Run(ctx, &got)
	if !errors.Is(err, context.Canceled) {
		t.Fatalf("keys %q, %v: want the stop", keys(got), err)
	}
	if r := o.Report(); r.Coverage.Complete || *r.Coverage.VanishedDirs != 0 {
		t.Fatalf("after a stop: complete %v, %d directories vanished", r.Coverage.Complete, *r.Coverage.VanishedDirs)
	}
	if n := after.Load(); n > 0 {
		t.Fatalf("%d requests sent after the stop", n)
	}
}

// slowTransport holds every request for which slow says so until the
// request's context ends, as a NameNode that does not answer does; it
// sends the others to next.
type slowTransport struct {
	next http.RoundTripper
	slow func(*http.Request) bool
}

func (s slowTransport) RoundTrip(r *http.Request) (*http.Response, error) {
	if s.slow(r) {
		<-r.Context().Done()
		return nil, r.Context().Err()
	}
	return s.next.RoundTrip(r)
}

// TestRequestTimeout: a page the NameNode does not answer within the
// request timeout is asked again, and the walk completes; each attempt is
// bounded by the timeout, not by the run.
func TestRequestTimeout(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		ns := webhdfstest.New(t, 1)
		ns.Put("/d/x", webhdfstest.File(1))
		var held atomic.Int64
		client := &http.Client{Transport: slowTransport{next: ns.Client().Transport, slow: func(r *http.Request) bool {
			return r.URL.Query().Get("op") == "LISTSTATUS_BATCH" && r.URL.Path == "/webhdfs/v1/d" && held.Add(1) == 1
		}}}
		start := time.Now()
		o, err := Open(t.Context(), "hdfs://emu", Options{NameNodes: ns.URLs(), HTTPClient: client, User: "alice", Workers: 1, Timeout: 30 * time.Second})
		if err != nil {
			t.Fatal(err)
		}
		prepared, err := o.Bound().Prepare(bind.Env{Order: order.Options{Workers: 1, Budget: 1 << 20}})
		if err != nil {
			t.Fatal(err)
		}
		var got rowSink
		_, err = prepared.Run(t.Context(), &got)
		if err != nil || !slices.Equal(keys(got), []string{"d/", "d/x"}) {
			t.Fatalf("keys %q, %v", keys(got), err)
		}
		v := o.Report().Stats.(*Stats).Counters.Value
		if held.Load() != 2 || v("retries") != 1 || v("timeouts") != 1 {
			t.Fatalf("%d asked, %d retries, %d timeouts: %s", held.Load(), v("retries"), v("timeouts"), o.Report().Brief)
		}
		if d := time.Since(start); d < 30*time.Second || d > 2*time.Minute {
			t.Fatalf("the walk took %v with one attempt held past a 30s timeout", d)
		}
	})
}

// TestAnswerTooLarge: a page past webhdfs.MaxBodyBytes fails the walk,
// naming the NameNode setting that bounds a page, after a bounded number
// of requests: it is not asked again until the run ends.
func TestAnswerTooLarge(t *testing.T) {
	ns := webhdfstest.New(t, 1)
	ns.Put("/d/x", webhdfstest.File(1))
	huge := `{"DirectoryListing":{"partialListing":{"FileStatuses":{"FileStatus":[]}},"remainingEntries":0,"pad":"` +
		strings.Repeat("x", webhdfs.MaxBodyBytes) + `"}}`
	var asked atomic.Int64
	ns.Fault = func(r webhdfstest.Request) *webhdfstest.Answer {
		if r.Op == "LISTSTATUS_BATCH" && r.Path == "/d" {
			if asked.Add(1) > 20 {
				t.Errorf("asked %d times", asked.Load())
				return &webhdfstest.Answer{Status: http.StatusOK, Body: `{"DirectoryListing":{"partialListing":{"FileStatuses":{"FileStatus":[]}},"remainingEntries":0}}`}
			}
			return &webhdfstest.Answer{Status: http.StatusOK, Body: huge}
		}
		return nil
	}
	_, rows, err := list(t, ns, "hdfs://emu", "", Options{Workers: 1})
	if err == nil || !strings.Contains(err.Error(), "dfs.ls.limit") {
		t.Fatalf("keys %q, %v; want the walk failed, naming dfs.ls.limit", keys(rows), err)
	}
	if n := asked.Load(); n > 5 {
		t.Fatalf("asked %d times", n)
	}
}
