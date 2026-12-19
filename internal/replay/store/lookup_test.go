// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package store

import (
	"bytes"
	"context"
	"fmt"
	"sync"
	"testing"
)

// TestLookupReadsOneKeyOutsideTheWindowCache: Lookup over a SeekParquet
// fixture returns the object at a key exactly, and nil for a key the fixture lacks, a prefix of a held key and
// a key past the last; it leaves the window cache as it was.
func TestLookupReadsOneKeyOutsideTheWindowCache(t *testing.T) {
	st, _, err := Open(context.Background(), writeWide(t, 30, 40), Options{Readers: 1})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	s := st.(*Sorted)
	ctx := context.Background()
	for _, key := range []string{"p0000/obj00001", "p0003/sub/obj00004", "root019", "p0029/obj00039"} {
		got, err := s.Lookup(ctx, []byte(key), Projection{})
		if err != nil || got == nil || string(got.Key) != key || got.Size == nil {
			t.Fatalf("%s: %+v %v", key, got, err)
		}
	}
	for _, key := range []string{"p0000/obj0000", "p0000/", "p0003/obj00004", "zzz", "", "p0000/obj00001\x00"} {
		if got, err := s.Lookup(ctx, []byte(key), Projection{}); err != nil || got != nil {
			t.Fatalf("%q: %+v %v", key, got, err)
		}
	}
	if ps, ok := s.PrefetchStats(); !ok || ps != (PrefetchStats{}) {
		t.Errorf("window cache after lookups: %+v (on %v)", ps, ok)
	}
	// The same key through Rows fills a window.
	rows, err := s.Rows(ctx, []byte("p0000/obj00001"), true, []byte("p0000/obj00001\x00"), 1, Projection{})
	if err != nil || len(rows) != 1 {
		t.Fatal(rows, err)
	}
	if ps, _ := s.PrefetchStats(); ps == (PrefetchStats{}) {
		t.Error("a one-row Rows read left no window-cache state; the check above shows nothing")
	}
}

// TestLookupAtGroupBoundariesAndBesideWalks: over a fixture of several
// row groups in pages of a few rows, Lookup finds every key, a row
// group's first and last among them, and finds nothing for the key just
// after each (an adjacent miss), while walks read the same store through
// Rows at the same time.
func TestLookupAtGroupBoundariesAndBesideWalks(t *testing.T) {
	var rows []wideRow
	for i := range 600 {
		rows = append(rows, wideRow{Key: fmt.Sprintf("d%02d/k%04d", i/40, i), Size: int64(i)})
	}
	dir := writeSeek(t, "swath-replay/objects/v1", 7, partOf(rows[:200]), partOf(rows[200:410]), partOf(rows[410:]))
	st, meta, err := Open(context.Background(), dir, Options{Readers: 4})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = st.Close() })
	if meta.RowGroups < 3 {
		t.Fatalf("%d row groups, want at least 3", meta.RowGroups)
	}
	s := st.(*Sorted)
	ctx := context.Background()
	var wg sync.WaitGroup
	for w := range 4 {
		wg.Go(func() {
			var from []byte
			for {
				got, err := s.Rows(ctx, from, false, nil, 13+w, Projection{})
				if err != nil {
					t.Error(err)
					return
				}
				if len(got) == 0 {
					return
				}
				from = got[len(got)-1].Key
			}
		})
	}
	for w := range 4 {
		wg.Go(func() {
			for i := w; i < len(rows); i += 4 {
				key := []byte(rows[i].Key)
				got, err := s.Lookup(ctx, key, Projection{})
				if err != nil || got == nil || !bytes.Equal(got.Key, key) || got.Size == nil || *got.Size != rows[i].Size {
					t.Errorf("%s: %+v %v", key, got, err)
					return
				}
				if miss, err := s.Lookup(ctx, append(bytes.Clone(key), 0), Projection{}); err != nil || miss != nil {
					t.Errorf("%s\\x00: %+v %v", key, miss, err)
					return
				}
			}
		})
	}
	wg.Wait()
}
