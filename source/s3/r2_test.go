// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3_test

import (
	"context"
	"errors"
	"fmt"
	"net/url"
	"slices"
	"strings"
	"sync/atomic"
	"testing"

	s3source "github.com/varveio/swath/internal/source/s3"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
	"github.com/varveio/swath/source/s3"
)

// openR2 serves keys from the R2 fake (s3test.R2: R2's measured order,
// NFC prefix matching and grouping) and opens it as Cloudflare R2 behind
// another host name (Compat), until the test ends.
func openR2(t *testing.T, keys []string) (*s3test.R2, *source.Source) {
	t.Helper()
	s3test.NoCredentials(t)
	f := s3test.NewR2(keys)
	src, err := s3.Open(context.Background(), s3test.Name, s3.Options{Endpoint: s3test.Serve(t, f), PathStyle: true, Anonymous: true,
		Region: "auto", Compat: s3.CompatR2})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { src.Close() })
	return f, src
}

// r2OrderKeys are keys the R2 fake lists out of byte order, as
// docs/sources/s3-compatible.md records R2 does: keys that are proper
// prefixes of others (a.jpg after a.jpg.orig, a marker d/ after d/0) and
// keys R2 sorts by their NFC form (a decomposed é, which sorts after f by
// its composed bytes and before it by its own). Beside them, many folders,
// for a walk to spread over, and a folder of more than one answer.
func r2OrderKeys() []string {
	keys := []string{"a", "a.jpg", "a.jpg.orig", "a.jpg_", "a/", "a/x", "a/x/", "a/x/y", "a0", "d/", "d/0", "d/0/", "d/0/z", "d/9", "d/:",
		"éa", "é/x", "f", "n/é.txt", "n/é.txt.orig", "n/f", "x.png", "x.png.metadata.json", "z~"}
	for i := range 30 {
		keys = append(keys, fmt.Sprintf("f%02d/", i), fmt.Sprintf("f%02d/k", i), fmt.Sprintf("f%02d/k.orig", i))
	}
	for i := range 1500 {
		keys = append(keys, fmt.Sprintf("big/%04d", i))
		if i%100 == 0 {
			keys = append(keys, fmt.Sprintf("big/%04d.orig", i))
		}
	}
	return keys
}

// noStartAfter fails if a request to f sent a start-after: a walk of R2
// relies on no seek in R2's order.
func noStartAfter(t *testing.T, f *s3test.R2) {
	t.Helper()
	for _, q := range f.Log() {
		if q.Has("start-after") {
			t.Fatalf("request %v sent a start-after", q)
		}
	}
}

// TestWalkR2EachKeyOnce: a walk of a bucket on Cloudflare R2 (Compat),
// whose listing is not in byte order, hands emit every key under its
// prefix exactly once, at one worker and at eight, and seeks nowhere in
// R2's order. A walk by key ranges either misses keys or fails here: one
// worker's one chain meets R2's order (a.jpg.orig before a.jpg).
func TestWalkR2EachKeyOnce(t *testing.T) {
	keys := r2OrderKeys()
	f, src := openR2(t, keys)
	if slices.IsSorted(f.Keys()) {
		t.Fatal("the fake lists the fixture in byte order: it tests nothing")
	}
	for _, prefix := range []string{"", "a", "a/", "d/", "big/", "n/", "f1", "none/"} {
		for _, workers := range []int{1, 8} {
			var got []string
			sum, err := src.Walk(context.Background(), listing.WalkRequest{Prefix: []byte(prefix), Workers: workers}, func(b listing.WalkBatch) error {
				for _, e := range b.Entries {
					if e.Kind != listing.KindObject || e.Size == nil || *e.Size != int64(len(e.Key)) {
						return fmt.Errorf("entry %q: kind %v, size %v", e.Key, e.Kind, e.Size)
					}
					got = append(got, string(e.Key))
				}
				return nil
			})
			if err != nil {
				t.Fatalf("%q at %d: %v", prefix, workers, err)
			}
			want := under(keys, prefix)
			slices.Sort(want)
			slices.Sort(got)
			if !slices.Equal(got, want) {
				t.Fatalf("%q at %d: %d keys, want %d (each once)\n got %q\nwant %q", prefix, workers, len(got), len(want), got, want)
			}
			if !sum.Complete || sum.Entries != int64(len(want)) {
				t.Fatalf("%q at %d: %+v", prefix, workers, sum)
			}
		}
	}
	noStartAfter(t, f)
}

// pageAll pages prefix's level of src at limit to its end: the object at
// exactly the prefix and the children, as the pages hand them, or the
// first error.
func pageAll(src *source.Source, prefix string, limit int) (self string, children []string, err error) {
	req := listing.PageRequest{Prefix: []byte(prefix), Limit: limit}
	for pages := 0; pages < 10_000; pages++ {
		page, err := src.Page(context.Background(), req)
		if err != nil {
			return self, children, err
		}
		if len(page.Entries) > limit {
			return self, children, fmt.Errorf("%d entries at limit %d", len(page.Entries), limit)
		}
		if page.Self != nil {
			self = string(page.Self.Key)
		}
		for _, e := range page.Entries {
			children = append(children, string(e.Key))
		}
		if page.Next == "" {
			return self, children, nil
		}
		req.Token = page.Next
	}
	return self, children, errors.New("the level does not end")
}

// TestPageR2Sorted: a level of a bucket on R2 that one answer holds is
// paged whole, once, in byte order, at every limit, though R2 answers it
// out of byte order (a marker after its folder's keys, a key after the
// keys it is a prefix of, NFC order); a level of more than one answer
// that R2 answers in byte order is paged across its answers whole, once,
// in order.
func TestPageR2Sorted(t *testing.T) {
	keys := r2OrderKeys()
	_, src := openR2(t, keys)
	for _, prefix := range []string{"", "a", "a/", "d/", "d/0/", "f07/", "big/00", "n/", "none/"} {
		for _, limit := range []int{1, 2, 7, 1000} {
			self, children, err := pageAll(src, prefix, limit)
			wantSelf, want := level(keys, prefix)
			if err != nil || self != wantSelf || !slices.Equal(children, want) {
				t.Fatalf("%q, limit %d: Self %q and %q, %v\nwant %q and %q", prefix, limit, self, children, err, wantSelf, want)
			}
		}
	}

	var ordered []string
	for i := range 1200 {
		ordered = append(ordered, fmt.Sprintf("m/%04d", i))
	}
	_, src = openR2(t, ordered)
	for _, limit := range []int{333, 1000, 5000} {
		_, children, err := pageAll(src, "m/", limit)
		if err != nil || !slices.Equal(children, ordered) {
			t.Fatalf("limit %d: %d children, %v; want the %d keys in order", limit, len(children), err, len(ordered))
		}
	}
}

// TestPageR2LongLevelOutOfOrder: a level of a bucket on R2 longer than
// one answer, which cannot be sorted, is refused with
// listing.ErrUnsupported (never paged out of byte order, nor
// ErrInvalidPage, a broken page) once R2's order shows: within an answer
// (big/0100.orig before big/0100), or across two (m/0999 in the second
// answer, after m/0999.x in the first). Every page served before is in
// byte order.
func TestPageR2LongLevelOutOfOrder(t *testing.T) {
	var across []string
	for i := range 999 {
		across = append(across, fmt.Sprintf("m/%04d", i))
	}
	// R2 lists m/0999.x 1,000th, the first answer's last, and m/0999 first
	// in the second.
	across = append(across, "m/0999.x", "m/0999")
	for i := 1000; i < 1100; i++ {
		across = append(across, fmt.Sprintf("m/%04d", i))
	}
	for _, c := range []struct {
		name, prefix string
		keys         []string
	}{
		{"within an answer", "big/", r2OrderKeys()},
		{"across answers", "m/", across},
	} {
		_, src := openR2(t, c.keys)
		for _, limit := range []int{333, 1000} {
			_, children, err := pageAll(src, c.prefix, limit)
			if !errors.Is(err, listing.ErrUnorderedLevel) || !errors.Is(err, listing.ErrUnsupported) || errors.Is(err, listing.ErrInvalidPage) || !strings.Contains(err.Error(), "not byte order") {
				t.Fatalf("%s, limit %d: %v after %d children, want ErrUnsupported", c.name, limit, err, len(children))
			}
			if !slices.IsSorted(children) {
				t.Fatalf("%s, limit %d: pages out of byte order", c.name, limit)
			}
		}
	}
}

// TestPageR2LevelOutgrowsAnswer: a level served sorted from one answer
// that no longer fits one by its next page is refused with
// listing.ErrUnsupported: its pages could not go on in byte order.
func TestPageR2LevelOutgrowsAnswer(t *testing.T) {
	f, src := openR2(t, []string{"a/1", "a/2", "a/3", "a/4"})
	var grown atomic.Bool
	f.Edit = func(_ url.Values, p *s3test.R2Page) {
		if grown.Load() {
			p.Truncated, p.Token = true, "more"
		}
	}
	// At Limit 2 the source asks the store for 2 (minAsk), so the first
	// page ends on the store's sorted cursor, not on a cut of its answer.
	page, err := src.Page(context.Background(), listing.PageRequest{Prefix: []byte("a/"), Limit: 2})
	if err != nil || page.Next == "" {
		t.Fatalf("%+v, %v", page, err)
	}
	grown.Store(true)
	if _, err := src.Page(context.Background(), listing.PageRequest{Prefix: []byte("a/"), Limit: 2, Token: page.Next}); !errors.Is(err, listing.ErrUnorderedLevel) || !errors.Is(err, listing.ErrUnsupported) {
		t.Fatalf("%v, want ErrUnorderedLevel, ErrUnsupported", err)
	}
}

// TestOpenR2Compat: Compat must name a store.
func TestOpenR2Compat(t *testing.T) {
	s3test.NoCredentials(t)
	if _, err := s3.Open(context.Background(), "bkt", s3.Options{Anonymous: true, Compat: "r3"}); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Fatalf("%v, want ErrInvalidRequest", err)
	}
}

// TestCompatValues: each Compat constant is the internal provider's own
// value, which Open passes on as it is.
func TestCompatValues(t *testing.T) {
	for _, c := range []struct {
		public   s3.Compat
		internal s3source.Compat
	}{{s3.CompatAuto, s3source.CompatAuto}, {s3.CompatS3, s3source.CompatS3}, {s3.CompatR2, s3source.CompatR2}, {s3.CompatB2, s3source.CompatB2}} {
		if string(c.public) != string(c.internal) {
			t.Errorf("Compat %q, the provider's %q", c.public, c.internal)
		}
	}
}
