// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package azblob

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/http/httputil"
	"net/url"
	"slices"
	"strings"
	"sync"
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

// hnsLive serves store over HTTP as the container c of the account acct
// with a hierarchical namespace (azblobtest.TreeHandler), through wrap
// when set, and opens it for walks, unsigned, with Options.RefuseHNS
// refuse.
func hnsLive(t *testing.T, store *azblobtest.TreeStore, wrap func(http.Handler) http.Handler, refuse bool) *Live {
	t.Helper()
	h := azblobtest.TreeHandler(store, "acct", "c")
	if wrap != nil {
		h = wrap(h)
	}
	srv := httptest.NewServer(h)
	t.Cleanup(srv.Close)
	l, err := OpenLive(context.Background(), Options{Account: "acct", Container: "c", Endpoint: srv.URL, Anonymous: true, RefuseHNS: refuse})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { l.Close() })
	return l
}

// lists records the List Blobs requests a handler is sent: their queries,
// and the most in flight at once.
type lists struct {
	mu      sync.Mutex
	queries []url.Values
	in      atomic.Int64
	most    atomic.Int64
	// hold, when set, runs before a request is served, while it counts as
	// in flight.
	hold func(q url.Values)
}

func (c *lists) wrap(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q := r.URL.Query()
		if q.Get("comp") != "list" {
			h.ServeHTTP(w, r)
			return
		}
		c.mu.Lock()
		c.queries = append(c.queries, q)
		c.mu.Unlock()
		n := c.in.Add(1)
		defer c.in.Add(-1)
		for most := c.most.Load(); n > most; most = c.most.Load() {
			if c.most.CompareAndSwap(most, n) {
				break
			}
		}
		if c.hold != nil {
			c.hold(q)
		}
		h.ServeHTTP(w, r)
	})
}

func (c *lists) sent() []url.Values {
	c.mu.Lock()
	defer c.mu.Unlock()
	return slices.Clone(c.queries)
}

// gathered is a live.Sink that keeps the entries it takes; hold, when
// set, runs before it takes a batch, and its error refuses the batch.
type gathered struct {
	mu      sync.Mutex
	entries []listing.Entry
	hold    func(ctx context.Context) error
}

func (g *gathered) Entries(ctx context.Context, entries []listing.Entry) error {
	if g.hold != nil {
		if err := g.hold(ctx); err != nil {
			return err
		}
	}
	g.mu.Lock()
	defer g.mu.Unlock()
	for _, e := range entries {
		e.Key = slices.Clone(e.Key)
		g.entries = append(g.entries, e)
	}
	return nil
}

func (*gathered) Unread(listing.Unread) {}

// keys are the entries' keys, sorted, repeats kept.
func (g *gathered) keys() []string {
	g.mu.Lock()
	defer g.mu.Unlock()
	keys := make([]string, len(g.entries))
	for i, e := range g.entries {
		keys[i] = string(e.Key)
	}
	slices.Sort(keys)
	return keys
}

// under are keys that begin with prefix.
func under(keys []string, prefix string) []string {
	var out []string
	for _, k := range keys {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	return out
}

// TestWalkHierarchical: a walk of an account with a hierarchical namespace
// lists it directory by directory, as Open's tree listing does, and hands
// on every file and directory under its prefix exactly once (the sorted
// keys equal the namespace's, no key twice): the container's walk has no
// row of its own, and a directory's walk has its directory's row, once,
// with the listing's properties, before its subtree. Each entry is an
// object: a file's size is its own, a directory's zero. The huge directory
// (big/, 2,500 files) spans several pages. At one worker, no two List
// Blobs requests are ever in flight at once.
func TestWalkHierarchical(t *testing.T) {
	store := azblobtest.NewTreeStore(hnsCorpus(2500))
	all := store.Keys()
	rec := &lists{}
	l := hnsLive(t, store, rec.wrap, false)
	for _, prefix := range []string{"", "deep/1/", "u/", "big/", "empty/", "deep/1/2/3/4/5/6/7/8/9/10/empty/"} {
		for _, workers := range []int{1, 4, 0} {
			rec.most.Store(0)
			g := &gathered{}
			if err := l.Walk(context.Background(), live.Walk{Prefix: []byte(prefix), Workers: workers}, g); err != nil {
				t.Fatalf("%q at %d workers: %v", prefix, workers, err)
			}
			want := under(all, prefix)
			if got := g.keys(); !slices.Equal(got, want) {
				t.Fatalf("%q at %d workers: %d keys, want %d; first difference %s", prefix, workers, len(got), len(want), firstDiff(got, want))
			}
			for _, e := range g.entries {
				size := int64(len(e.Key))
				if strings.HasSuffix(string(e.Key), "/") {
					size = 0
				}
				if e.Kind != listing.KindObject || e.Size == nil || *e.Size != size || e.LastModified == nil {
					t.Fatalf("%q at %d workers: entry %q: kind %v, size %v, last modified %v", prefix, workers, e.Key, e.Kind, e.Size, e.LastModified)
				}
			}
			if most := rec.most.Load(); workers == 1 && most != 1 {
				t.Fatalf("%q at one worker: %d List Blobs requests in flight at once", prefix, most)
			}
		}
	}
}

// TestWalkHierarchicalParallel: a walk of a hierarchical namespace at more
// than one worker lists directories at once. Each directory listing below
// the container's waits until another is in flight beside it; one that
// waited in vain fails the test.
func TestWalkHierarchicalParallel(t *testing.T) {
	store := azblobtest.NewTreeStore(hnsCorpus(10))
	met := make(chan struct{})
	var arrived atomic.Int64
	var alone atomic.Bool
	rec := &lists{hold: func(q url.Values) {
		if q.Get("prefix") == "" {
			return
		}
		if arrived.Add(1) == 2 {
			close(met)
		}
		select {
		case <-met:
		case <-time.After(10 * time.Second): // bounds a walk that never lists two at once
			alone.Store(true)
		}
	}}
	l := hnsLive(t, store, rec.wrap, false)
	g := &gathered{}
	if err := l.Walk(context.Background(), live.Walk{Workers: 4}, g); err != nil {
		t.Fatal(err)
	}
	if alone.Load() || rec.most.Load() < 2 {
		t.Fatalf("at four workers, at most %d List Blobs requests in flight at once: directories were not listed in parallel", rec.most.Load())
	}
	if got, want := g.keys(), store.Keys(); !slices.Equal(got, want) {
		t.Fatalf("%d keys, want %d; first difference %s", len(got), len(want), firstDiff(got, want))
	}
}

// TestWalkHierarchicalPrefix: in a hierarchical namespace a walk's prefix
// must be "" or a directory's key: one that ends inside a name, or that
// holds an empty name, is listing.ErrInvalidRequest once admission has
// found the namespace hierarchical, before any List Blobs request. A
// directory key that names no directory (nothing there, or a file) walks
// nothing, with no error, after one List Blobs request, the lookup of its
// row.
func TestWalkHierarchicalPrefix(t *testing.T) {
	store := azblobtest.NewTreeStore(hnsCorpus(10))
	rec := &lists{}
	l := hnsLive(t, store, rec.wrap, false)
	for _, c := range []struct {
		prefix string
		err    error
		lists  int
	}{
		{"dee", listing.ErrInvalidRequest, 0},
		{"deep/1", listing.ErrInvalidRequest, 0},
		{"a-", listing.ErrInvalidRequest, 0},
		{"/", listing.ErrInvalidRequest, 0},
		{"deep//", listing.ErrInvalidRequest, 0},
		{"/deep/", listing.ErrInvalidRequest, 0},
		{"none/", nil, 1},
		{"deep/none/", nil, 1},
		{"c/", nil, 1}, // c is a file
		{"a-c/y/", nil, 1},
	} {
		before := len(rec.sent())
		g := &gathered{}
		err := l.Walk(context.Background(), live.Walk{Prefix: []byte(c.prefix), Workers: 4}, g)
		sent := len(rec.sent()) - before
		switch {
		case c.err != nil && !errors.Is(err, c.err):
			t.Errorf("%q: %v, want %v", c.prefix, err, c.err)
		case c.err != nil && !strings.Contains(err.Error(), "must be \"\" or a directory's key"):
			t.Errorf("%q: %v does not say what a prefix must be", c.prefix, err)
		case c.err == nil && err != nil:
			t.Errorf("%q: %v, want none", c.prefix, err)
		case len(g.entries) != 0 || sent != c.lists:
			t.Errorf("%q: %d entries after %d List Blobs requests, want none after %d", c.prefix, len(g.entries), sent, c.lists)
		}
	}
}

// TestWalkHierarchicalRefuseHNS: a walk of a source opened with
// Options.RefuseHNS refuses a hierarchical namespace as v0.5.0-rc.1 did,
// listing.ErrUnsupported, "only flat accounts are listed", before any
// List Blobs request.
func TestWalkHierarchicalRefuseHNS(t *testing.T) {
	store := azblobtest.NewTreeStore(hnsCorpus(10))
	rec := &lists{}
	l := hnsLive(t, store, rec.wrap, true)
	for _, prefix := range []string{"", "deep/", "dee"} {
		g := &gathered{}
		err := l.Walk(context.Background(), live.Walk{Prefix: []byte(prefix)}, g)
		if !errors.Is(err, listing.ErrUnsupported) || !strings.Contains(err.Error(), "has a hierarchical namespace (account information); only flat accounts are listed") ||
			len(rec.sent()) != 0 || len(g.entries) != 0 {
			t.Fatalf("%q: %v after %d List Blobs requests and %d entries, want ErrUnsupported before any", prefix, err, len(rec.sent()), len(g.entries))
		}
	}
}

// TestWalkHierarchicalCancel: a hierarchical namespace's walk whose
// context ends returns the context's error and hands on nothing more:
// cancelled while the lookup of its directory's row is in flight, before
// any entry; and cancelled while its sink holds the first batch of its
// subtree, at one worker and at several, after which no batch follows.
func TestWalkHierarchicalCancel(t *testing.T) {
	t.Run("lookup", func(t *testing.T) {
		store := azblobtest.NewTreeStore(hnsCorpus(10))
		reached, release := make(chan struct{}), make(chan struct{})
		var once sync.Once
		rec := &lists{hold: func(url.Values) {
			once.Do(func() {
				close(reached)
				<-release
			})
		}}
		l := hnsLive(t, store, rec.wrap, false)
		defer close(release)
		ctx, cancel := context.WithCancel(context.Background())
		g := &gathered{}
		done := make(chan error, 1)
		go func() { done <- l.Walk(ctx, live.Walk{Prefix: []byte("deep/"), Workers: 4}, g) }()
		select {
		case <-reached:
		case err := <-done:
			t.Fatalf("the walk ended with %v before its first List Blobs request", err)
		}
		if q := rec.sent()[0]; q.Get("prefix") != "deep" || q.Get("maxresults") != "1" {
			t.Fatalf("the first List Blobs request is %v, want the lookup of deep", q)
		}
		cancel()
		if err := <-done; !errors.Is(err, context.Canceled) || len(g.entries) != 0 || len(rec.sent()) != 1 {
			t.Fatalf("%v after %d entries and %d List Blobs requests, want the cancellation before any entry, after the lookup only", err, len(g.entries), len(rec.sent()))
		}
	})
	for _, workers := range []int{1, 4} {
		t.Run(fmt.Sprintf("subtree/w%d", workers), func(t *testing.T) {
			store := azblobtest.NewTreeStore(hnsCorpus(10))
			ctx, cancel := context.WithCancel(context.Background())
			defer cancel()
			var batches atomic.Int64
			g := &gathered{}
			g.hold = func(context.Context) error {
				// the directory's own row is the first batch; the first
				// of its subtree the second
				if batches.Add(1) == 2 {
					cancel()
				}
				return nil
			}
			l := hnsLive(t, store, nil, false)
			err := l.Walk(ctx, live.Walk{Prefix: []byte("deep/"), Workers: workers}, g)
			if !errors.Is(err, context.Canceled) {
				t.Fatalf("%v, want the cancellation", err)
			}
			// deep/ is a chain of directories, listed one after another
			// whatever the workers: no batch is under way beside the
			// second, so none may follow it
			if n := batches.Load(); n != 2 {
				t.Fatalf("%d batches handed on, want none after the second, which cancelled the walk", n)
			}
		})
	}
}
