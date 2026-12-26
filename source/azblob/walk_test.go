// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package azblob_test

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/source/azblob/azblobtest"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

// queries records the List Blobs queries a fake store is sent.
type queries struct {
	mu   sync.Mutex
	all  []url.Values
	sent atomic.Int64 // every request, the namespace's included
}

func (q *queries) record(h http.Handler) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		q.sent.Add(1)
		if v := r.URL.Query(); v.Get("comp") == "list" {
			q.mu.Lock()
			q.all = append(q.all, v)
			q.mu.Unlock()
		}
		time.Sleep(time.Millisecond)
		h.ServeHTTP(w, r)
	})
}

// TestWalkEachEntryOnce: a walk of a flat account's container, whose names
// Azure lists in UTF-16 order (azblobtest.Keys), hands emit every blob
// under its prefix once, through many ranges at eight workers and through
// one request chain at one; it completes with nothing unread, and every
// request it sends, the namespace's admission included, reaches the
// observer on its context.
func TestWalkEachEntryOnce(t *testing.T) {
	noCredentials(t)
	keys := azblobtest.Keys()
	rec := &queries{}
	src := open(t, serve(t, rec.record(namespace("false", new(atomic.Int32), azblobtest.Handler(azblobtest.NewStore(keys), account, container)))))

	for _, c := range []struct {
		prefix  string
		workers int
	}{{"", 8}, {"", 1}, {"f/", 8}, {"p", 4}, {"none/", 8}} {
		rec.mu.Lock()
		before := len(rec.all)
		rec.mu.Unlock()
		sentBefore := rec.sent.Load()
		obs := &observed{}
		ctx := objfile.WithObserver(context.Background(), obs)
		var got []string
		var unread int
		sum, err := src.Walk(ctx, listing.WalkRequest{Prefix: []byte(c.prefix), Workers: c.workers}, func(b listing.WalkBatch) error {
			for _, e := range b.Entries {
				if e.Kind != listing.KindObject || e.Size == nil || *e.Size != int64(len(e.Key)) {
					return fmt.Errorf("entry %q: kind %v, size %v", e.Key, e.Kind, e.Size)
				}
				got = append(got, string(e.Key))
			}
			unread += len(b.Unread)
			return nil
		})
		if err != nil {
			t.Fatalf("%q at %d: %v", c.prefix, c.workers, err)
		}

		slices.Sort(got)
		var want []string
		for _, k := range keys {
			if strings.HasPrefix(k, c.prefix) {
				want = append(want, k)
			}
		}
		slices.Sort(want)
		want = slices.Compact(want)
		if !slices.Equal(got, want) {
			t.Fatalf("%q at %d: %d keys, want %d", c.prefix, c.workers, len(got), len(want))
		}
		if ev := sum.Evidence; sum.Namespace != "flat" || sum.Entries != int64(len(got)) || unread != 0 || ev.Unlocated == nil || *ev.Unlocated != 0 {
			t.Errorf("%q at %d: %+v, unread %d", c.prefix, c.workers, sum, unread)
		}

		rec.mu.Lock()
		lists := rec.all[before:]
		rec.mu.Unlock()
		starts := 0
		for _, q := range lists {
			if q.Get("startFrom") != "" && q.Get("marker") == "" {
				starts++
			}
		}
		switch {
		case c.workers == 1 && starts != 0:
			t.Errorf("sequential: %d ranges started after a key", starts)
		case c.prefix == "" && c.workers > 1 && starts < 2:
			t.Errorf("%q at %d: %d ranges started after a key, want a walk spread over several", c.prefix, c.workers, starts)
		}
		if n := rec.sent.Load() - sentBefore; int64(len(obs.seen)) != n {
			t.Errorf("%q at %d: the observer saw %d requests, the store %d", c.prefix, c.workers, len(obs.seen), n)
		}
	}
}

// TestWalkHierarchical: a walk of a hierarchical-namespace account lists
// it directory by directory and hands emit every file and directory under
// its prefix once, a directory's own row included (none for the
// container), at one worker and at eight, and completes; a prefix that
// ends inside a name is listing.ErrInvalidRequest, before any List Blobs
// request.
func TestWalkHierarchical(t *testing.T) {
	noCredentials(t)
	store := azblobtest.NewTreeStore([]string{"a/x", "a-b", "a.b", "a0", "b/", "u/\U00010000", "u/\uff5a", "deep/1/2/leaf", "deep/1/empty/", "deep/f"})
	rec := &queries{}
	src := open(t, serve(t, rec.record(azblobtest.TreeHandler(store, account, container))))

	for _, prefix := range []string{"", "deep/", "deep/1/", "u/", "none/"} {
		for _, workers := range []int{8, 1} {
			var got []string
			sum, err := src.Walk(context.Background(), listing.WalkRequest{Prefix: []byte(prefix), Workers: workers}, func(b listing.WalkBatch) error {
				for _, e := range b.Entries {
					got = append(got, string(e.Key))
				}
				return nil
			})
			if err != nil || !sum.Complete || sum.Namespace != "hierarchical" {
				t.Fatalf("%q at %d: %v, %+v", prefix, workers, err, sum)
			}
			slices.Sort(got)
			var want []string
			for _, k := range store.Keys() {
				if strings.HasPrefix(k, prefix) {
					want = append(want, k)
				}
			}
			if !slices.Equal(got, want) {
				t.Fatalf("%q at %d: %q, want %q", prefix, workers, got, want)
			}
		}
	}

	rec.mu.Lock()
	before := len(rec.all)
	rec.mu.Unlock()
	_, err := src.Walk(context.Background(), listing.WalkRequest{Prefix: []byte("dee")}, func(listing.WalkBatch) error { return nil })
	rec.mu.Lock()
	sent := len(rec.all) - before
	rec.mu.Unlock()
	if !errors.Is(err, listing.ErrInvalidRequest) || sent != 0 {
		t.Fatalf("a prefix inside a name: %v after %d List Blobs requests, want ErrInvalidRequest before any", err, sent)
	}
}

// TestWalkRefuseHNS: a walk of a source opened by source.Open with
// AzureRefuseHNS refuses, before any List Blobs request, an account whose
// Get Account Information says its namespace is hierarchical, and one
// whose namespace no call establishes (no header, and no Data Lake host
// behind a custom endpoint), in v0.5.0-rc.1's words: listing.ErrUnsupported,
// "only flat accounts are listed". Without it the hierarchical namespace
// is walked (TestWalkHierarchical), and the one no call establishes is
// refused, worded otherwise, after the one List Blobs request that probes
// it for a directory, as the command's admission does.
func TestWalkRefuseHNS(t *testing.T) {
	noCredentials(t)
	for _, c := range []struct{ hns, want, without string }{
		{"true", "has a hierarchical namespace (account information); only flat accounts are listed", ""},
		{"", "cannot establish that its namespace is flat (", "cannot establish its namespace ("},
	} {
		for _, refuse := range []bool{true, false} {
			if !refuse && c.without == "" {
				continue // walked
			}
			rec := &queries{}
			endpoint := serve(t, rec.record(namespace(c.hns, new(atomic.Int32), azblobtest.Handler(azblobtest.NewStore([]string{"a/b"}), account, container))))
			src, err := source.Open(context.Background(), "az://"+account+"/"+container, source.Options{Endpoint: endpoint, Anonymous: true, Azure: source.AzureOptions{RefuseHNS: refuse}})
			if err != nil {
				t.Fatal(err)
			}
			_, err = src.Walk(context.Background(), listing.WalkRequest{}, func(listing.WalkBatch) error { return nil })
			src.Close()

			want := map[bool]string{true: c.want, false: c.without}[refuse]
			probed := len(rec.all) == 1 && rec.all[0].Get("delimiter") == "/" && rec.all[0].Get("maxresults") == "1"
			if !errors.Is(err, listing.ErrNotFlat) || !errors.Is(err, listing.ErrUnsupported) || !strings.Contains(err.Error(), want) ||
				strings.Contains(err.Error(), "only flat accounts are listed") != refuse || (refuse && len(rec.all) != 0) || (!refuse && !probed) {
				t.Errorf("hns %q, AzureRefuseHNS %v: %v after List Blobs requests %v, want ErrUnsupported %q after the probe only without AzureRefuseHNS, before any with it",
					c.hns, refuse, err, rec.all, want)
			}
		}
	}
}

// TestWalkAssumeFlat: with AzureAssumeFlat a walk lists an account whose
// namespace no call establishes, beside AzureRefuseHNS too, which refuses
// it otherwise (TestWalkRefuseHNS). It does not overrule an account that
// says its namespace is hierarchical.
func TestWalkAssumeFlat(t *testing.T) {
	noCredentials(t)
	for _, c := range []struct {
		name, hns string
		refuse    bool
		want      string // the refusal, "" for a walk
	}{
		{"not told", "", false, ""},
		{"not told, refusing a hierarchical one", "", true, ""},
		{"told hierarchical", "true", true, "has a hierarchical namespace"},
	} {
		t.Run(c.name, func(t *testing.T) {
			endpoint := serve(t, namespace(c.hns, new(atomic.Int32), azblobtest.Handler(azblobtest.NewStore([]string{"a/b", "c"}), account, container)))
			src, err := source.Open(context.Background(), "az://"+account+"/"+container,
				source.Options{Endpoint: endpoint, Anonymous: true, Azure: source.AzureOptions{AssumeFlat: true, RefuseHNS: c.refuse}})
			if err != nil {
				t.Fatal(err)
			}
			defer src.Close()
			var keys []string
			_, err = src.Walk(context.Background(), listing.WalkRequest{}, func(b listing.WalkBatch) error {
				for _, e := range b.Entries {
					keys = append(keys, string(e.Key))
				}
				return nil
			})
			if c.want != "" {
				if !errors.Is(err, listing.ErrUnsupported) || !strings.Contains(err.Error(), c.want) {
					t.Fatalf("%v, want ErrUnsupported %q", err, c.want)
				}
				return
			}
			slices.Sort(keys)
			if err != nil || !slices.Equal(keys, []string{"a/b", "c"}) {
				t.Fatalf("%q, %v", keys, err)
			}
		})
	}
}
