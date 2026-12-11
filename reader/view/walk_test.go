// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// walked is what a walk handed emit: every entry, copied, and every
// Unread.
type walked struct {
	entries []listing.Entry
	unread  []listing.Unread
}

// walk runs req on inv, keeping copies of what it hands emit, and checks
// that emit is never called concurrently unless req allows it.
func walk(t *testing.T, inv *Inventory, req listing.WalkRequest) (walked, listing.WalkSummary, error) {
	t.Helper()
	var w walked
	var inEmit atomic.Int32
	var mu sync.Mutex
	s, err := inv.Walk(context.Background(), req, func(b listing.WalkBatch) error {
		if inEmit.Add(1) != 1 && (!req.ConcurrentEmit || req.Workers == 1) {
			t.Error("emit called concurrently")
		}
		defer inEmit.Add(-1)
		mu.Lock()
		defer mu.Unlock()
		for i := range b.Entries {
			w.entries = append(w.entries, *cloneEntry(&b.Entries[i]))
		}
		w.unread = append(w.unread, b.Unread...)
		return nil
	})
	return w, s, err
}

func keysOf(entries []listing.Entry) []string {
	out := make([]string, len(entries))
	for i, e := range entries {
		out[i] = string(e.Key) + " " + e.Kind.String()
	}
	slices.Sort(out)
	return out
}

// under lists what a walk of prefix hands on, from the records alone:
// every record whose key begins with it.
func under(rs []rec, prefix string, isLocal bool) []string {
	var out []string
	for _, r := range rs {
		if strings.HasPrefix(r.key, prefix) {
			out = append(out, r.key+" "+kindOf(r, isLocal).String())
		}
	}
	slices.Sort(out)
	return out
}

// TestWalkEveryEntryOnce walks every level of every schema's fixture,
// sequentially and in parallel shards: each entry the records give comes
// back once, with its values, and no other.
func TestWalkEveryEntryOnce(t *testing.T) {
	for _, id := range append(slices.Clone(objectSchemas), reader.LocalV1) {
		t.Run(string(id), func(t *testing.T) {
			isLocal := id == reader.LocalV1
			rs := objects()
			if isLocal {
				rs = tree()
			}
			byKey := map[string]rec{}
			for _, r := range rs {
				byKey[r.key] = r
			}
			inv := open(t, write(t, fixture{id: id, rows: rs}))
			for _, prefix := range scopes(rs, isLocal) {
				for _, req := range []listing.WalkRequest{
					{Prefix: []byte(prefix), Workers: 1},
					{Prefix: []byte(prefix), Workers: 4},
					{Prefix: []byte(prefix), Workers: 4, ConcurrentEmit: true},
					{Prefix: []byte(prefix), Workers: 1, ConcurrentEmit: true},
				} {
					w, s, err := walk(t, inv, req)
					if err != nil {
						t.Fatalf("walk %+v: %v", req, err)
					}
					want := under(rs, prefix, isLocal)
					if got := keysOf(w.entries); !slices.Equal(got, want) {
						t.Fatalf("walk %q workers %d:\n got %q\nwant %q", prefix, req.Workers, got, want)
					}
					if s.Entries != int64(len(w.entries)) || len(w.unread) != 0 || !s.Complete {
						t.Fatalf("walk %+v: summary %+v, unread %v", req, s, w.unread)
					}
					for _, e := range w.entries {
						if r := byKey[string(e.Key)]; !sameEntry(e, r, isLocal) {
							t.Fatalf("entry %+v, want %+v", e, r)
						}
					}
				}
			}
		})
	}
}

// TestWalkEmitError: an error from emit stops the walk and comes back
// unchanged, whichever way it walks.
func TestWalkEmitError(t *testing.T) {
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: objects()}))
	stop := errors.New("stop here")
	for _, req := range []listing.WalkRequest{{Workers: 1}, {Workers: 4}} {
		calls := 0
		_, err := inv.Walk(context.Background(), req, func(listing.WalkBatch) error {
			calls++
			if calls == 2 {
				return stop
			}
			return nil
		})
		if err != stop || calls != 2 {
			t.Errorf("%+v: %v after %d calls", req, err, calls)
		}
	}
}

// TestWalkScopeAndDirectories: a walk outside the scope is ErrOutOfScope;
// one of an inventory whose coverage is not complete finishes and is not
// Complete; a local directory the inventory has as another kind, or below a
// symbolic link, is ErrNotDirectory,
// one it proves absent ErrNotFound, one at or under an entry of unknown
// kind neither; an empty one is its own entry.
func TestWalkScopeAndDirectories(t *testing.T) {
	ext := extension(reader.S3ObjectsV1)
	ext["scope"] = map[string]any{"kind": "prefix", "prefix": "a/"}
	prefixed := open(t, write(t, fixture{id: reader.S3ObjectsV1, ext: ext, rows: objects()[1:5]}))
	if _, _, err := walk(t, prefixed, listing.WalkRequest{}); !errors.Is(err, listing.ErrOutOfScope) {
		t.Errorf("walk outside the scope: %v", err)
	}
	if w, s, err := walk(t, prefixed, listing.WalkRequest{Prefix: []byte("a/c/")}); err != nil || len(w.entries) != 1 || string(s.Evidence.Scope) != "a/" {
		t.Errorf("walk inside the scope: %+v, %+v, %v", w, s, err)
	}
	partial := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: objects(), ext: coverage(extension(reader.S3ObjectsV1), map[string]any{"complete": false})}))
	if _, s, err := walk(t, partial, listing.WalkRequest{}); err != nil || s.Complete {
		t.Errorf("walk of an inventory whose coverage is not complete: %+v, %v", s, err)
	}

	files := open(t, write(t, fixture{id: reader.LocalV1, rows: tree()}))
	for prefix, want := range map[string]error{"missing/": listing.ErrNotFound, "a.txt/": listing.ErrNotDirectory, "link/x/": listing.ErrNotDirectory} {
		if _, _, err := walk(t, files, listing.WalkRequest{Prefix: []byte(prefix)}); !errors.Is(err, want) {
			t.Errorf("walk %q: %v, want %v", prefix, err, want)
		}
	}
	for _, prefix := range []string{"u/", "u/x/"} {
		if w, _, err := walk(t, files, listing.WalkRequest{Prefix: []byte(prefix)}); err != nil || len(w.entries) != 0 {
			t.Errorf("walk %q under an entry of unknown kind: %+v, %v", prefix, w, err)
		}
	}
	if w, _, err := walk(t, files, listing.WalkRequest{Prefix: []byte("empty/")}); err != nil || len(w.entries) != 1 || w.entries[0].Kind != listing.KindDir {
		t.Errorf("walk of an empty directory: %+v, %v", w, err)
	}
}

// TestWalkCancelled: a cancelled ctx ends the walk with its error, and
// the summary counts what it handed on and says it did not finish.
func TestWalkCancelled(t *testing.T) {
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: objects()}))
	for _, req := range []listing.WalkRequest{{Workers: 1}, {Workers: 4}, {Workers: 4, ConcurrentEmit: true}} {
		ctx, cancel := context.WithCancel(context.Background())
		var handed atomic.Int64
		s, err := inv.Walk(ctx, req, func(b listing.WalkBatch) error {
			handed.Add(int64(len(b.Entries)))
			cancel()
			return nil
		})
		if handed := handed.Load(); !errors.Is(err, context.Canceled) || s.Complete || s.Entries != handed || handed == 0 {
			t.Errorf("%+v: %+v, %v; want the context's error, unfinished, %d entries", req, s, err, handed)
		}
		cancel()
	}
}

// TestWalkLargeParallel: a parallel walk of a dataset of many parts hands
// every key once.
func TestWalkLargeParallel(t *testing.T) {
	rs := make([]rec, 5000)
	for i := range rs {
		rs[i] = rec{key: fmt.Sprintf("k/%06d", i), size: ptr(int64(i))}
	}
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: rs, pageRows: 64, partBytes: 16 << 10}))
	seen := map[string]int{}
	w, _, err := walk(t, inv, listing.WalkRequest{Workers: 8})
	if err != nil {
		t.Fatal(err)
	}
	for _, e := range w.entries {
		seen[string(e.Key)]++
	}
	if len(seen) != len(rs) {
		t.Fatalf("%d keys, want %d", len(seen), len(rs))
	}
	for k, n := range seen {
		if n != 1 {
			t.Fatalf("%q handed %d times", k, n)
		}
	}
}

// TestWalkAllocations: a walk allocates per batch, not per entry or value
// (an entry's values are valid only until emit returns), sequentially and
// in parallel shards.
func TestWalkAllocations(t *testing.T) {
	rs := make([]rec, 4096)
	for i := range rs {
		at := base.Add(time.Duration(i) * time.Second)
		rs[i] = rec{key: fmt.Sprintf("f%05d", i), kind: "file", size: ptr(int64(i)), alloc: ptr(int64(4096)), modified: &at,
			links: ptr[uint32](1), inode: ptr(uint64(i)), dev: ptr[uint64](64)}
	}
	inv := open(t, write(t, fixture{id: reader.LocalV1, rows: rs, pageRows: 1024, partBytes: 1 << 20}))
	for _, req := range []listing.WalkRequest{{Workers: 1}, {Workers: 4}, {Workers: 4, ConcurrentEmit: true}} {
		allocs := testing.AllocsPerRun(5, func() {
			if _, err := inv.Walk(context.Background(), req, func(listing.WalkBatch) error { return nil }); err != nil {
				t.Fatal(err)
			}
		})
		if perEntry := allocs / float64(len(rs)); perEntry > 1 {
			t.Errorf("%+v: %.2f allocations an entry, want at most 1", req, perEntry)
		}
	}
}

// manyParts is a dataset of 5000 keys in many small parts, so that a
// parallel walk has several shards.
func manyParts(t *testing.T) (*Inventory, []rec) {
	t.Helper()
	rs := make([]rec, 5000)
	for i := range rs {
		rs[i] = rec{key: fmt.Sprintf("k/%06d", i), size: ptr(int64(i))}
	}
	return open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: rs, pageRows: 64, partBytes: 16 << 10})), rs
}

// TestWalkConcurrentEmit: with ConcurrentEmit a parallel walk calls emit
// from several workers at once, and hands every key once. The first two
// calls hold each other until both are inside emit; the walk fails the
// test if a second call never comes while the first is held.
func TestWalkConcurrentEmit(t *testing.T) {
	inv, rs := manyParts(t)
	both := make(chan struct{})
	var arrived atomic.Int32
	var mu sync.Mutex
	seen := map[string]int{}
	s, err := inv.Walk(context.Background(), listing.WalkRequest{Workers: 8, ConcurrentEmit: true}, func(b listing.WalkBatch) error {
		switch arrived.Add(1) {
		case 1:
			select {
			case <-both:
			case <-time.After(10 * time.Second):
				t.Error("no second emit started while the first was held: emit is not concurrent")
			}
		case 2:
			close(both)
		}
		mu.Lock()
		defer mu.Unlock()
		for _, e := range b.Entries {
			seen[string(e.Key)]++
		}
		return nil
	})
	if err != nil || !s.Complete || s.Entries != int64(len(rs)) {
		t.Fatalf("walk: %+v, %v; want %d entries, complete", s, err, len(rs))
	}
	if len(seen) != len(rs) {
		t.Fatalf("%d keys, want %d", len(seen), len(rs))
	}
	for k, n := range seen {
		if n != 1 {
			t.Fatalf("%q handed %d times", k, n)
		}
	}
}

// TestWalkConcurrentEmitError: an error from one of several concurrent
// emits comes back unchanged, with a summary of what emit accepted, and
// no call comes after Walk returns.
func TestWalkConcurrentEmitError(t *testing.T) {
	inv, _ := manyParts(t)
	stop := errors.New("stop here")
	var calls, accepted atomic.Int64
	var returned atomic.Bool
	s, err := inv.Walk(context.Background(), listing.WalkRequest{Workers: 8, ConcurrentEmit: true}, func(b listing.WalkBatch) error {
		if returned.Load() {
			t.Error("emit called after Walk returned")
		}
		if calls.Add(1) == 3 {
			return stop
		}
		accepted.Add(int64(len(b.Entries)))
		return nil
	})
	returned.Store(true)
	if err != stop || calls.Load() < 3 || s.Complete || s.Entries != accepted.Load() {
		t.Fatalf("%v after %d calls, summary %+v with %d accepted; want %v, incomplete, the accepted entries", err, calls.Load(), s, accepted.Load(), stop)
	}
}

// TestHandAfterEmitError: once emit has returned an error, a batch handed
// on afterwards, as another worker of a walk of concurrent emits does, does
// not reach emit and gets that error.
func TestHandAfterEmitError(t *testing.T) {
	stop := errors.New("stop here")
	calls := 0
	w := &walker{emit: func(listing.WalkBatch) error {
		calls++
		return stop
	}}
	batch := []listing.Entry{{Key: []byte("k")}}
	if err := w.hand(batch); err != stop {
		t.Fatalf("first hand: %v", err)
	}
	if err := w.hand(batch); err != stop || calls != 1 || w.entries != 0 {
		t.Fatalf("second hand: %v after %d calls, %d entries; want %v after 1 call", err, calls, w.entries, stop)
	}
}

// TestWalkNothingAfterEmitStops: an emit that returns seekparquet.Stop,
// which SeekParquet takes for the end of its scan, still stops the walk:
// Walk returns it, and the walk hands on none of its unread places after.
func TestWalkNothingAfterEmitStops(t *testing.T) {
	ext := coverage(extension(reader.S3ObjectsV1), map[string]any{
		"complete": false, "unreadable": 1, "unread_recorded": true,
		"unread": []map[string]any{{"key_base64": []byte("bulk/"), "reason": "io_error"}},
	})
	inv := open(t, write(t, fixture{id: reader.S3ObjectsV1, rows: objects(), ext: ext}))
	if w, _, err := walk(t, inv, listing.WalkRequest{Workers: 1}); err != nil || len(w.unread) != 1 {
		t.Fatalf("a whole walk: %d unread, %v; want 1", len(w.unread), err)
	}

	for _, req := range []listing.WalkRequest{
		{Workers: 1},
		{Workers: 4},
		{Workers: 4, ConcurrentEmit: true},
	} {
		var unread atomic.Int32
		s, err := inv.Walk(context.Background(), req, func(b listing.WalkBatch) error {
			unread.Add(int32(len(b.Unread)))
			return seekparquet.Stop
		})
		if err != seekparquet.Stop || unread.Load() != 0 || s.Unread != 0 || s.Complete {
			t.Errorf("walk %+v: %v, %d unread handed on, summary %+v; want seekparquet.Stop and none", req, err, unread.Load(), s)
		}
	}
}

// TestHandAfterAnotherFails: a worker whose own emit succeeded while
// another's failed counts its batch and returns the other's error, so it
// stops scanning.
func TestHandAfterAnotherFails(t *testing.T) {
	stop := errors.New("stop here")
	w := &walker{}
	w.emit = func(listing.WalkBatch) error {
		w.mu.Lock()
		w.emitErr = stop // another worker's call failed meanwhile
		w.mu.Unlock()
		return nil
	}
	if err := w.hand([]listing.Entry{{Key: []byte("k")}}); err != stop || w.entries != 1 {
		t.Fatalf("hand: %v with %d entries; want %v with 1", err, w.entries, stop)
	}
}
