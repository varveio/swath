// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3_test

import (
	"context"
	"errors"
	"fmt"
	"math"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

// served counts the list requests a store is sent, and those that start a
// range: a start-after and no continuation token.
type served struct {
	requests atomic.Int64
	starts   atomic.Int64
}

// serveKeys serves gofakes3's bucket s3test.Name holding keys, each
// object's size its key's length, every answer delayed by delay.
func serveKeys(t *testing.T, keys []string, delay time.Duration) (string, *served) {
	t.Helper()
	s := &served{}
	h := s3test.Handler(s3test.Backend(t, keys))
	if delay > 0 {
		h = s3test.Delayed(h, delay)
	}
	return s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if q := r.URL.Query(); q.Get("list-type") == "2" {
			s.requests.Add(1)
			if q.Get("start-after") != "" && q.Get("continuation-token") == "" {
				s.starts.Add(1)
			}
		}
		h.ServeHTTP(w, r)
	})), s
}

// walkKeys are 10,000 objects in 20 folders, and an object at exactly one
// folder's prefix, "p03/".
func walkKeys() []string {
	keys := append(s3test.Keys(10_000, 20), "p03/")
	slices.Sort(keys)
	return keys
}

// under is the keys that begin with prefix.
func under(keys []string, prefix string) []string {
	var out []string
	for _, k := range keys {
		if strings.HasPrefix(k, prefix) {
			out = append(out, k)
		}
	}
	return out
}

// walked is what a walk handed emit: its keys, in the order emitted, and
// how many places it could not read.
type walked struct {
	keys   []string
	unread int
}

// walk walks src with req, keeping what it emits and checking each entry
// as gofakes3 serves it: an object whose size is its key's length.
func walk(t *testing.T, ctx context.Context, src *source.Source, req listing.WalkRequest) (walked, listing.WalkSummary, error) {
	t.Helper()
	var w walked
	sum, err := src.Walk(ctx, req, func(b listing.WalkBatch) error {
		for _, e := range b.Entries {
			if e.Kind != listing.KindObject || e.Size == nil || *e.Size != int64(len(e.Key)) || e.LastModified == nil {
				return fmt.Errorf("entry %q: kind %v, size %v", e.Key, e.Kind, e.Size)
			}
			w.keys = append(w.keys, string(e.Key))
		}
		w.unread += len(b.Unread)
		return nil
	})
	return w, sum, err
}

// TestWalkEachEntryOnce: a walk hands emit every object under its prefix
// once, the object at exactly the prefix included, through many ranges
// at eight workers and through one request chain at one; it completes
// with nothing unread, and every request it sends reaches the observer on
// its context.
func TestWalkEachEntryOnce(t *testing.T) {
	s3test.NoCredentials(t)
	keys := walkKeys()
	endpoint, srv := serveKeys(t, keys, time.Millisecond)
	src := open(t, endpoint, s3test.Name)

	for _, c := range []struct {
		prefix  string
		workers int
	}{{"", 8}, {"", 1}, {"p03/", 8}, {"p0", 4}, {"none/", 8}} {
		srv.requests.Store(0)
		srv.starts.Store(0)
		obs := &observed{}
		ctx := objfile.WithObserver(context.Background(), obs)
		w, sum, err := walk(t, ctx, src, listing.WalkRequest{Prefix: []byte(c.prefix), Workers: c.workers})
		if err != nil {
			t.Fatalf("%q at %d: %v", c.prefix, c.workers, err)
		}

		slices.Sort(w.keys)
		if want := under(keys, c.prefix); !slices.Equal(w.keys, want) {
			t.Fatalf("%q at %d: %d keys, want %d", c.prefix, c.workers, len(w.keys), len(want))
		}
		ev := sum.Evidence
		if sum.Entries != int64(len(w.keys)) || w.unread != 0 ||
			ev.Unlocated == nil || *ev.Unlocated != 0 || ev.Started == nil || ev.Finished == nil {
			t.Errorf("%q at %d: %+v, unread %v, evidence %+v", c.prefix, c.workers, sum, w.unread, ev)
		}
		switch starts := srv.starts.Load(); {
		case c.workers == 1 && starts != 0:
			t.Errorf("sequential: %d ranges started after a key", starts)
		case c.prefix == "" && c.workers > 1 && starts < 4:
			t.Errorf("%q at %d: %d ranges started after a key, want a walk spread over several", c.prefix, c.workers, starts)
		}
		if n := int64(len(obs.seen)); n != srv.requests.Load() {
			t.Errorf("%q at %d: the observer saw %d requests, the store %d", c.prefix, c.workers, n, srv.requests.Load())
		}
	}
}

// holding serves walkKeys, and can stop a walk at its second batch with a
// request of another range in flight (emitted): once the first batch is out
// it answers one more request, and holds the others until their client gives
// up. It is outside the synctest bubble its client is in: no connection is
// kept, whose reads would never be idle to the bubble, so synctest.Wait
// returns once every request has ended.
type holding struct {
	*httptest.Server
	requests atomic.Int64  // received
	answers  atomic.Int64  // requests still answered
	held     chan struct{} // closed once one is held
	overdue  chan struct{} // closed when the test has run far too long
	batches  int64         // emitted
}

func hold(t *testing.T) *holding {
	t.Helper()
	s := &holding{held: make(chan struct{}), overdue: make(chan struct{})}
	s.answers.Store(math.MaxInt64)
	var once sync.Once
	h := s3test.Handler(s3test.Backend(t, walkKeys()))
	s.Server = httptest.NewUnstartedServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		s.requests.Add(1)
		if s.answers.Add(-1) < 0 {
			once.Do(func() { close(s.held) })
			select {
			case <-r.Context().Done():
			case <-s.overdue:
			}
			return
		}
		h.ServeHTTP(w, r)
	}))
	s.Config.SetKeepAlivesEnabled(false)
	s.Start()
	t.Cleanup(s.Close)
	// On the real clock: the bubble's stands still while a request is out.
	watchdog := time.AfterFunc(30*time.Second, func() { close(s.overdue) })
	t.Cleanup(func() { watchdog.Stop() })
	return s
}

// emitted counts a batch, and says whether the walk is to stop at it.
func (s *holding) emitted() bool {
	if s.batches++; s.batches == 1 {
		s.answers.Store(1)
		return false
	}
	select {
	case <-s.held:
	case <-s.overdue:
	}
	return true
}

// ended fails the test if the watchdog ended the walk.
func (s *holding) ended(t *testing.T) {
	t.Helper()
	select {
	case <-s.overdue:
	default:
		return
	}
	select {
	case <-s.held:
		t.Fatal("the walk did not give up the request held")
	default:
		t.Fatal("the hold never engaged")
	}
}

// tally counts the requests a call begins, and those not ended yet.
type tally struct{ begun, open atomic.Int64 }

func (n *tally) Begin(objfile.Request) func(objfile.RequestResult) {
	n.begun.Add(1)
	n.open.Add(1)
	return func(objfile.RequestResult) { n.open.Add(-1) }
}

func (n *tally) BatchPlanned(int64, int64, int64) {}

func (n *tally) CacheHit(int64) {}

// TestWalkStopsAtEmitError: an error from emit, at the first batch or with
// another range's request in flight, is returned unchanged; the walk gives up
// the requests in flight and begins at most one more per worker, all of them
// ended when Walk returns, and emits and sends nothing more.
func TestWalkStopsAtEmitError(t *testing.T) {
	s3test.NoCredentials(t)
	for _, c := range []struct {
		name string
		at   int64 // the batch emit fails at
	}{{"first batch", 1}, {"request in flight", 2}} {
		t.Run(c.name, func(t *testing.T) {
			srv := hold(t)
			synctest.Test(t, func(t *testing.T) {
				src := open(t, srv.URL, s3test.Name)
				const workers = 8
				failed := errors.New("the caller's own failure")
				var requests tally
				var batches, before int64
				_, err := src.Walk(objfile.WithObserver(t.Context(), &requests), listing.WalkRequest{Workers: workers}, func(listing.WalkBatch) error {
					batches++
					if c.at == 2 && !srv.emitted() {
						return nil
					}
					before = requests.begun.Load()
					return failed
				})
				srv.ended(t)
				if err != failed {
					t.Fatalf("err %v, want the emit's own", err)
				}
				open, sent := requests.open.Load(), requests.begun.Load()
				time.Sleep(time.Minute) // a retry or a requeued range would be sent by then
				synctest.Wait()
				if batches != c.at || open != 0 || sent-before > workers || requests.begun.Load() != sent {
					t.Errorf("%d batches; %d requests begun after emit failed; as Walk returned %d in flight, %d begun after", batches, sent-before, open, requests.begun.Load()-sent)
				}
			})
			srv.Close() // every request sent has been counted
			if n := srv.requests.Load(); n > 16 {
				t.Errorf("the store was sent %d requests, want at most 16", n)
			}
		})
	}
}

// TestWalkCancelled: a walk whose context ends returns the context's
// error, with a summary that counts what emit took and says the walk did
// not finish, no request of its own in flight, and emits and sends nothing more.
func TestWalkCancelled(t *testing.T) {
	s3test.NoCredentials(t)
	srv := hold(t)
	synctest.Test(t, func(t *testing.T) {
		src := open(t, srv.URL, s3test.Name)
		ctx, cancel := context.WithCancel(t.Context())
		defer cancel()
		var requests tally
		var took int64
		sum, err := src.Walk(objfile.WithObserver(ctx, &requests), listing.WalkRequest{Workers: 8}, func(b listing.WalkBatch) error {
			took += int64(len(b.Entries))
			if srv.emitted() {
				cancel()
			}
			return nil
		})
		srv.ended(t)
		open, sent, returned := requests.open.Load(), requests.begun.Load(), srv.batches
		time.Sleep(time.Minute) // a retry or a requeued range would be sent by then
		synctest.Wait()
		if !errors.Is(err, context.Canceled) || open != 0 || requests.begun.Load() != sent || srv.batches != returned || sum.Entries != took || sum.Evidence.Unlocated != nil {
			t.Fatalf("err %v, %d requests in flight as Walk returned, %d requests and %d batches after, %+v", err, open, requests.begun.Load()-sent, srv.batches-returned, sum)
		}
	})
}

// TestWalkConcurrent: walks of one source at once each emit their own
// prefix's keys, once.
func TestWalkConcurrent(t *testing.T) {
	s3test.NoCredentials(t)
	keys := walkKeys()
	endpoint, _ := serveKeys(t, keys, time.Millisecond)
	src := open(t, endpoint, s3test.Name)

	prefixes := []string{"", "p0", "p1", ""}
	got := make([][]string, len(prefixes))
	errs := make([]error, len(prefixes))
	var wg sync.WaitGroup
	for i, p := range prefixes {
		wg.Go(func() {
			var w walked
			w, _, errs[i] = walk(t, context.Background(), src, listing.WalkRequest{Prefix: []byte(p), Workers: 6})
			got[i] = w.keys
		})
	}
	wg.Wait()
	for i, p := range prefixes {
		slices.Sort(got[i])
		if want := under(keys, p); errs[i] != nil || !slices.Equal(got[i], want) {
			t.Errorf("%q: %d keys, want %d, %v", p, len(got[i]), len(want), errs[i])
		}
	}
}

// TestWalkRefuses: a request of the wrong form is refused before any
// request.
func TestWalkRefuses(t *testing.T) {
	s3test.NoCredentials(t)
	endpoint, srv := serveKeys(t, []string{"a"}, 0)
	src := open(t, endpoint, s3test.Name)
	emit := func(listing.WalkBatch) error { return nil }
	for name, c := range map[string]struct {
		req  listing.WalkRequest
		emit func(listing.WalkBatch) error
		want error
	}{
		"no emit":   {listing.WalkRequest{}, nil, listing.ErrInvalidRequest},
		"a NUL":     {listing.WalkRequest{Prefix: []byte("a\x00")}, emit, listing.ErrInvalidRequest},
		"not UTF-8": {listing.WalkRequest{Prefix: []byte{0xff}}, emit, listing.ErrInvalidRequest},
		"workers":   {listing.WalkRequest{Workers: -1}, emit, listing.ErrInvalidRequest},
	} {
		if _, err := src.Walk(context.Background(), c.req, c.emit); !errors.Is(err, c.want) {
			t.Errorf("%s: %v, want %v", name, err, c.want)
		}
	}
	if n := srv.requests.Load(); n != 0 {
		t.Errorf("%d requests", n)
	}
}

// TestWrongRegion: a bucket in another region exists, so a page and a walk
// of it are ErrInvalidRequest, not ErrNotFound, and a lookup is unknown for
// that reason; the message names the region and not the command's flag.
func TestWrongRegion(t *testing.T) {
	s3test.NoCredentials(t)
	endpoint := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("X-Amz-Bucket-Region", "eu-west-1")
		w.Header().Set("Content-Type", "application/xml")
		w.WriteHeader(http.StatusMovedPermanently)
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><Error><Code>PermanentRedirect</Code><Message>elsewhere</Message></Error>`)
	}))
	src := open(t, endpoint, "bkt")
	_, perr := src.Page(context.Background(), listing.PageRequest{Limit: 10})
	_, werr := src.Walk(context.Background(), listing.WalkRequest{}, func(listing.WalkBatch) error { return nil })
	r, lerr := src.Lookup(context.Background(), []byte("k"))
	if lerr != nil || r.State != listing.LookupUnknown {
		t.Fatalf("lookup: %v, %v", r.State, lerr)
	}

	for _, err := range []error{perr, werr, r.Reason} {
		if !errors.Is(err, listing.ErrInvalidRequest) || errors.Is(err, listing.ErrNotFound) || !strings.Contains(err.Error(), "eu-west-1") || strings.Contains(err.Error(), "--s3-region") {
			t.Errorf("%v", err)
		}
	}
}

// TestWalkRefusesObjectWithoutSize: an object listed without a size is
// ErrInvalidPage to a walk, never a size of zero.
func TestWalkRefusesObjectWithoutSize(t *testing.T) {
	s3test.NoCredentials(t)
	endpoint := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		w.Header().Set("Content-Type", "application/xml")
		fmt.Fprint(w, `<?xml version="1.0" encoding="UTF-8"?><ListBucketResult><Name>bkt</Name><IsTruncated>false</IsTruncated>`+
			`<Contents><Key>a/b</Key><LastModified>2024-01-02T03:04:05.000Z</LastModified></Contents></ListBucketResult>`)
	}))
	src := open(t, endpoint, "bkt")
	emit := func(listing.WalkBatch) error { return nil }
	if _, err := src.Walk(context.Background(), listing.WalkRequest{Prefix: []byte("a/")}, emit); !errors.Is(err, listing.ErrInvalidPage) {
		t.Errorf("walk: %v", err)
	}
}
