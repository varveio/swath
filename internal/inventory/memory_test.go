// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package inventory

import (
	"context"
	"encoding/base64"
	"math"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"runtime/metrics"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/source/scalefake"
	"github.com/varveio/swath/internal/textout"
)

// memShape is goes-like: 400,000 keys of at least 120 bytes in 40
// folders, served as real ListObjectsV2 XML (scalefake) and parsed by the
// production parser, whose page strings are views of one arena per page.
var memShape = scalefake.Shape{Keys: 400_000, Fanout: []int{40}, KeyLen: 120, Seed: 7}

// slowFirst delays every request that starts below the slow key (its
// start-after or continuation key; the scope's start without either) by d,
// the rest by fast: the first range's pages are slow, so every range after
// it finishes ahead of the frontier and waits there.
func slowFirst(h http.Handler, slow string, d, fast time.Duration) http.Handler {
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		wait := fast
		if below(r, slow) {
			wait = d
		}
		select {
		case <-time.After(wait):
		case <-r.Context().Done():
			return
		}
		h.ServeHTTP(w, r)
	})
}

// below says whether r lists keys from below the slow key: its
// start-after or continuation key, or the scope's start without either; a
// delimited request is not.
func below(r *http.Request, slow string) bool {
	v := r.URL.Query()
	start := v.Get("start-after")
	if tok := v.Get("continuation-token"); tok != "" {
		if raw, err := base64.RawURLEncoding.DecodeString(tok); err == nil && len(raw) > 0 {
			start = max(start, string(raw[1:]))
		}
	}
	return v.Get("delimiter") == "" && start < slow
}

// holdFirst holds every request that starts below the slow key (below)
// until hold is closed, but the first: the listing's first page, which the
// ranges after it are split from, is answered. held is closed when a
// request is first held.
func holdFirst(h http.Handler, slow string, hold <-chan struct{}, held chan<- struct{}) http.Handler {
	var first atomic.Bool
	var once sync.Once
	return http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if below(r, slow) && !first.CompareAndSwap(false, true) {
			once.Do(func() { close(held) })
			select {
			case <-hold:
			case <-r.Context().Done():
				return
			}
		}
		h.ServeHTTP(w, r)
	})
}

func liveHeap() int64 {
	s := []metrics.Sample{{Name: heapLive}}
	metrics.Read(s)
	return int64(s[0].Value.Uint64())
}

// TestRetainedBoundsDoNotPinPages (synthetic, labeled: memShape, the
// first 3,000 keys' requests delayed 3 s and the rest 1 ms, 32 workers,
// a 4 MiB row budget, ordered text output, spill on): while the first range
// is held up, every other range lists, splits and finishes ahead of the
// frontier. A finished range waits there with its bounds, and a lower
// child's lo is the cursor of its parent's last page. Were that a view of
// the page, each waiting range would keep its parent's whole page arena
// alive (about 1,000 × key and ETag), which the budget charges as a node of
// about 150 bytes. The peak live heap must stay within a bound of the
// budget and the pages in flight, 44 MiB. That bounds the envelope, not the
// copy: with the cursor left a view of its page this test still passes
// (2026-11-19); keyrange's TestRetainedBoundsAreCopies checks the copy.
//
// The peak is the live heap the last collection marked, sampled every
// 100 ms, so a collection that lands while the pages in flight and the spill
// writers' buffers peak together reads high for one sample. Under -race,
// ten runs read +30 to +47 MiB (2026-11-08), one over the bound. That noise
// is transient, so the run is repeated and the smallest of the peaks is held
// to the bound: a transient high shows in rarely more than one run.
func TestRetainedBoundsDoNotPinPages(t *testing.T) {
	if testing.Short() {
		t.Skip("a 400,000-key listing")
	}
	s3test.NoCredentials(t)
	t.Setenv("TMPDIR", t.TempDir()) // the text run spills beside its file; nothing may land in the real TMPDIR
	ks, err := scalefake.New(memShape)
	if err != nil {
		t.Fatal(err)
	}
	const workers, budget, runs = 32, 4 << 20, 3
	// The pages in flight: a response body and its arena per worker,
	// about 300 KB each at this shape, twice over for the parser's pooled
	// scratch; the budget three times over for row structs, publish
	// batches and the frontier path.
	bound := int64(3*budget + workers*2*512<<10)
	least := int64(math.MaxInt64)
	for i := range runs {
		srv := httptest.NewServer(slowFirst(scalefake.NewServer(ks, scalefake.Options{}), ks.Key(3000), 3*time.Second, time.Millisecond))
		t.Cleanup(srv.Close)
		runtime.GC()
		base := liveHeap()
		out := filepath.Join(t.TempDir(), "keys.tsv")
		sum, err := Run(context.Background(), Config{
			Source: SourceConfig{URI: "s3://bkt", Options: &S3Config{Endpoint: srv.URL, PathStyle: true, Anonymous: true, Policy: keyrange.Policy{}}},
			Output: OutputConfig{Text: &textout.Config{Path: out, Format: textout.TSV}},
			// Four formatters (beyond what the budget admits, as asked): their
			// queued batches are charged to the same budget.
			Limits: Limits{Workers: workers, RowBudget: budget, Encoders: 4}})
		srv.Close() // before the next run's baseline; the cleanup covers early exits
		if err != nil {
			t.Fatal(err)
		}
		if sum.Text.Formatters != 4 {
			t.Fatalf("%d formatters, want 4", sum.Text.Formatters)
		}
		res := sum.Resources
		grew := res.PeakHeapLiveBytes - base
		least = min(least, grew)
		t.Logf("run %d: %d rows; peak live heap +%d MiB (bound %d MiB, budget %d MiB); peak nodes %d, peak ahead %d rows, frontier stuck %d ms, max buffered %d KiB, spill %d rows",
			i+1, sum.Output.RowsEmitted, grew>>20, bound>>20, budget>>20, res.PeakNodes, res.PeakAheadRows, res.MaxFrontierStuckNs/1e6, res.PeakBufferedBytes>>10, res.Spill.Rows)
		if sum.Output.RowsEmitted != memShape.Keys {
			t.Fatalf("listed %d of %d", sum.Output.RowsEmitted, memShape.Keys)
		}
		if res.PeakNodes < 100 || res.Spill.Rows == 0 || res.MaxFrontierStuckNs < int64(time.Second) {
			t.Fatalf("the frontier was not held up long enough to matter: %+v", res)
		}
		if fi, err := os.Stat(out); err != nil || fi.Size() == 0 {
			t.Fatalf("no output: %v", err)
		}
	}
	if least > bound {
		t.Fatalf("peak live heap grew by at least %d MiB in each of %d runs, over %d MiB: retained ranges pin their pages", least>>20, runs, bound>>20)
	}
}

// TestCountOnlyHoldsNothing: a dry run over the same held-up frontier
// counts every key without ordering them. Nothing is buffered or spilled
// (no file ever appears under TMPDIR, the report's spill is absent and its
// order-stage peaks zero), the count is the keyspace's, and the live heap
// stays at the pages in flight.
func TestCountOnlyHoldsNothing(t *testing.T) {
	if testing.Short() {
		t.Skip("a 400,000-key listing")
	}
	s3test.NoCredentials(t)
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	ks, err := scalefake.New(memShape)
	if err != nil {
		t.Fatal(err)
	}
	srv := httptest.NewServer(slowFirst(scalefake.NewServer(ks, scalefake.Options{}), ks.Key(3000), time.Second, time.Millisecond))
	t.Cleanup(srv.Close)
	stop, seen, listErr := make(chan struct{}), make(chan int), make(chan error, 1)
	go func() { // anything created under TMPDIR while the run goes
		n := 0
		for {
			es, err := os.ReadDir(tmp)
			if err != nil { // a failed listing is not an empty TMPDIR
				select {
				case listErr <- err:
				default:
				}
			}
			n = max(n, len(es))
			select {
			case <-stop:
				seen <- n
				return
			case <-time.After(5 * time.Millisecond):
			}
		}
	}()
	const workers = 32
	runtime.GC()
	base := liveHeap()
	sum, err := Run(context.Background(), Config{
		Source: SourceConfig{URI: "s3://bkt", Options: &S3Config{Endpoint: srv.URL, PathStyle: true, Anonymous: true}},
		Limits: Limits{Workers: workers, RowBudget: MinRowBudget}})
	close(stop)
	created := <-seen
	select {
	case err := <-listErr:
		t.Fatalf("listing TMPDIR: %v", err)
	default:
	}
	if err != nil {
		t.Fatal(err)
	}
	res := sum.Resources
	t.Logf("synthetic: %d rows; peak live heap +%d MiB; peak nodes %d", sum.Output.RowsEmitted, (res.PeakHeapLiveBytes-base)>>20, res.PeakNodes)
	if sum.Outcome.Status != StatusListed || sum.Output.RowsEmitted != memShape.Keys {
		t.Fatalf("%s: %d rows of %d", sum.Outcome.Status, sum.Output.RowsEmitted, memShape.Keys)
	}
	if created != 0 || res.Spill != nil || res.Features["spill"] || res.Features["order"] {
		t.Fatalf("a dry run spilled or ordered: %d entries under TMPDIR, spill %+v, features %v", created, res.Spill, res.Features)
	}
	if res.PeakBufferedBytes != 0 || res.PeakAheadRows != 0 || res.MaxFrontierStuckNs != 0 || res.PeakMarkers != 0 || res.PeakNodes == 0 {
		t.Fatalf("a dry run reports order-stage use: %+v", res)
	}
	// Pages in flight, and the race detector's share. A count that held
	// its rows would grow by 136 to 175 MiB.
	if grew := res.PeakHeapLiveBytes - base; grew > workers*2*512<<10+8<<20+raceHeapBytes {
		t.Fatalf("peak live heap grew by %d MiB holding only pages in flight", grew>>20)
	}
}

// TestUnorderedTextHoldsNothing: unordered text (--no-sort) with the first
// range's pages held until most of the keyspace has been written. While
// the range is held, the rows past it are already in the output, the
// destination's directory holds the pending file alone and TMPDIR nothing
// (no spill scratch, beside the file or elsewhere). Like a dry run it holds
// no row: the report's spill is absent, its order-stage peaks zero and
// features.order false, and the live heap stays at the pages in flight and
// the batches being formatted, where an ordered text run holds the rows
// ahead of its frontier (TestRetainedBoundsDoNotPinPages spills them). The
// file holds each key of the keyspace once.
func TestUnorderedTextHoldsNothing(t *testing.T) {
	if testing.Short() {
		t.Skip("a 400,000-key listing")
	}
	s3test.NoCredentials(t)
	tmp := t.TempDir()
	t.Setenv("TMPDIR", tmp)
	ks, err := scalefake.New(memShape)
	if err != nil {
		t.Fatal(err)
	}
	hold, held := make(chan struct{}), make(chan struct{})
	release := sync.OnceFunc(func() { close(hold) })
	defer release()
	srv := httptest.NewServer(holdFirst(scalefake.NewServer(ks, scalefake.Options{}), ks.Key(3000), hold, held))
	t.Cleanup(srv.Close)
	const workers = 32
	dir := t.TempDir()
	out := filepath.Join(dir, "keys.tsv")
	progress := &Progress{}
	runtime.GC()
	base := liveHeap()
	type result struct {
		sum Report
		err error
	}
	done := make(chan result, 1)
	go func() {
		sum, err := Run(context.Background(), Config{
			Source:   SourceConfig{URI: "s3://bkt", Options: &S3Config{Endpoint: srv.URL, PathStyle: true, Anonymous: true}},
			Output:   OutputConfig{Text: &textout.Config{Path: out, Format: textout.TSV, Columns: []string{textout.KeyColumn}, NoHeader: true, Unordered: true}},
			Limits:   Limits{Workers: workers, RowBudget: MinRowBudget},
			Progress: progress})
		done <- result{sum, err}
	}()
	// Half the keyspace written while the first range is held: a sorted run
	// would hold all of it ahead of its frontier.
	deadline := time.Now().Add(60 * time.Second)
	for progress.Snapshot().Ordered < memShape.Keys/2 {
		select {
		case r := <-done:
			t.Fatalf("the run ended with the first range held: %v", r.err)
		case <-time.After(10 * time.Millisecond):
		}
		if time.Now().After(deadline) {
			t.Fatalf("%d rows written with the first range held, want %d", progress.Snapshot().Ordered, memShape.Keys/2)
		}
	}
	select {
	case <-held:
	default:
		t.Fatal("no request was held: the test proves nothing")
	}
	if es := entries(t, dir); len(es) != 1 || !strings.HasPrefix(es[0], ".keys.tsv.") {
		t.Fatalf("beside the output while the first range is held: %q, want the pending file alone", es)
	}
	if es := entries(t, tmp); len(es) != 0 {
		t.Fatalf("TMPDIR holds %q while the first range is held", es)
	}
	release()
	r := <-done
	sum, err := r.sum, r.err
	if err != nil {
		t.Fatal(err)
	}
	if es := entries(t, tmp); len(es) != 0 {
		t.Fatalf("TMPDIR holds %q", es)
	}
	res := sum.Resources
	t.Logf("synthetic: %d rows; peak live heap +%d MiB; peak nodes %d; %d formatters", sum.Output.RowsEmitted, (res.PeakHeapLiveBytes-base)>>20, res.PeakNodes, sum.Text.Formatters)
	if sum.Outcome.Status != StatusWritten || sum.Output.RowsEmitted != memShape.Keys || sum.Output.Text.Rows != memShape.Keys || sum.Text.Formatters != workers {
		t.Fatalf("%s: %d rows of %d, %d written, %d formatters", sum.Outcome.Status, sum.Output.RowsEmitted, memShape.Keys, sum.Output.Text.Rows, sum.Text.Formatters)
	}
	if res.Spill != nil || res.Features["spill"] || res.Features["order"] || res.Drain != nil {
		t.Fatalf("unordered text spilled or ordered: spill %+v, features %v", res.Spill, res.Features)
	}
	if res.PeakBufferedBytes != 0 || res.PeakAheadRows != 0 || res.MaxFrontierStuckNs != 0 || res.PeakMarkers != 0 || res.PeakNodes == 0 {
		t.Fatalf("unordered text reports order-stage use: %+v", res)
	}
	// Pages in flight and a formatted batch per worker, and the race
	// detector's share. Holding the rows ahead of the frontier would grow
	// it by over 100 MiB.
	if grew := res.PeakHeapLiveBytes - base; grew > workers*3*512<<10+8<<20+raceHeapBytes {
		t.Fatalf("peak live heap grew by %d MiB holding only pages in flight", grew>>20)
	}
	b, err := os.ReadFile(out)
	if err != nil {
		t.Fatal(err)
	}
	got := strings.Split(strings.TrimSuffix(string(b), "\n"), "\n")
	slices.Sort(got)
	for i, k := range got {
		if int64(i) >= memShape.Keys || k != ks.Key(int64(i)) {
			t.Fatalf("line %d of the sorted file is %q, want %q", i, k, ks.Key(min(int64(i), memShape.Keys-1)))
		}
	}
	if int64(len(got)) != memShape.Keys {
		t.Fatalf("%d lines, want %d", len(got), memShape.Keys)
	}
}
