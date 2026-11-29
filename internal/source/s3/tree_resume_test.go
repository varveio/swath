// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3_test

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"math/rand/v2"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/shapes"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/s3"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/source/tree"
)

// walkR2 lists root on the fake at u through the folder walk and the
// order stage, restarted after the key after when restart is set.
func walkR2(t *testing.T, u, root string, page, workers int, restart bool, after string) ([]schema.Row[s3.Object], *s3.OpenedTree) {
	t.Helper()
	opt := s3.Options{Endpoint: u, PathStyle: true, Anonymous: true, Region: "us-east-1", Listing: s3.ListingTree, Workers: workers}
	opt.Policy.PageSize = page
	inv, err := s3.Open(context.Background(), root, opt)
	if err != nil {
		t.Fatal(err)
	}
	o := inv.(*s3.OpenedTree)
	if restart {
		if err := o.Restart(after); err != nil {
			t.Fatal(err)
		}
	}
	l, err := inv.Bound().Prepare(bind.Env{Order: order.Options{Workers: workers, Budget: 64 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	c := &rows{}
	if _, err := l.Run(context.Background(), c); err != nil {
		t.Fatalf("%s page %d workers %d after %+q: %v", root, page, workers, after, err)
	}
	return c.rows, o
}

// TestTreeRestartOnR2: the folder walk restarted after a key K it listed
// (OpenedTree.Restart, a resume) lists from the R2 fake exactly the rows
// of the full listing after K, so the rows up to K and the restarted
// listing are the full listing: for every shape and for keys R2 orders
// and groups its own way (markers, empty segments, a decomposed folder, a
// deep chain), under a source prefix that does not end in '/' too, at
// pages of 1, 2 and 1,000 keys, K the first and last keys, their
// neighbours, six keys between and folder markers (for a shape at pages of
// 1 and 2 keys, three keys). A restarted walk
// sends no start-after and lists no folder wholly before K: each
// request's prefix is one K starts with (K's path, read again) or sorts
// after K.
func TestTreeRestartOnR2(t *testing.T) {
	s3test.NoCredentials(t)
	type bucket struct {
		name, prefix string
		keys         []string
	}
	odd := []string{"/", "//", "///x", "a", "a-b", "a.b", "a.jpg", "a.jpg.orig", "a/", "a//", "a//b", "a/x", "a/x/", "a/x/y", "a0", "d/", "d/0", "d/0/", "d/9",
		"logs", "logs-old/1", "logs/", "logs/2", "logs/3/4", "nfd/e\u0301/x", "nfd/e\u0301/y", "nfd/f", "z~", "\x7f", "日本/x", "\U0010FFFF"}
	deep := "deep/"
	for i := range 12 {
		deep += fmt.Sprintf("%d/", i)
		odd = append(odd, deep, deep+"leaf")
	}
	buckets := []bucket{{"odd keys", "", odd}, {"odd keys under logs", "logs", odd}, {"odd keys under a/", "a/", odd}, {"odd keys under deep/0/1", "deep/0/1", odd}}
	odds := len(buckets)
	for _, sh := range shapes.All {
		if keys := sh.Keys(100); len(keys) <= 1000 {
			buckets = append(buckets, bucket{sh.Name, "", keys})
		}
	}
	for bi, b := range buckets {
		f := s3test.NewR2(b.keys)
		u := s3test.Serve(t, f)
		root := "s3://" + s3test.Name + "/" + b.prefix
		for _, page := range []int{1, 2, 1000} {
			full, _ := walkR2(t, u, root, page, 8, false, "")
			n := 0
			for _, k := range b.keys {
				if strings.HasPrefix(k, b.prefix) {
					n++
				}
			}
			if len(full) != n || n < 4 {
				t.Fatalf("%s page %d: the full listing has %d rows, the scope %d keys", b.name, page, len(full), n)
			}
			cuts := []int{0, 1, n / 7, n / 4, n / 3, n / 2, 2 * n / 3, 6 * n / 7, n - 2, n - 1}
			for i, r := range full {
				if strings.HasSuffix(r.Key, "/") && len(cuts) < 24 {
					cuts = append(cuts, i)
				}
			}
			if page < 1000 && bi >= odds {
				// A shape a key or two a page: three cuts, which differ
				// from shape to shape.
				cuts = []int{(bi % 7) * n / 7, n / 2, n - 1 - bi%2}
			}
			slices.Sort(cuts)
			for ci, i := range slices.Compact(cuts) {
				k := full[i].Key
				what := fmt.Sprintf("%s page %d after %+q (row %d of %d)", b.name, page, k, i, n)
				before := len(f.Log())
				got, o := walkR2(t, u, root, page, 1+7*(ci%2), true, k)
				if want := full[i+1:]; !slices.Equal(got, want) {
					t.Fatalf("%s: %d rows, want %d:\n got %+q\nwant %+q", what, len(got), len(want), head(got), head(want))
				}
				for _, q := range f.Log()[before:] {
					p := q.Get("prefix")
					if q.Has("start-after") || q.Get("delimiter") != "/" || !strings.HasPrefix(k, p) && p < k && !checked(k, p) {
						t.Fatalf("%s: request %v: a restarted walk sends no start-after, always the delimiter, and lists no folder wholly before the key but to check a name that may have another spelling", what, q)
					}
				}
				rep := o.Report()
				if v := rep.Stats.(*s3.Stats).Counters.Value("tree.resume_folders_reread"); v != int64(strings.Count(k[len(o.Options().Prefix[:strings.LastIndexByte(o.Options().Prefix, '/')+1]):], "/"))+1 || !rep.Coverage.Complete {
					t.Fatalf("%s: %d folders read again, complete %v: want one per folder on the key's path", what, v, rep.Coverage.Complete)
				}
			}
		}
	}
}

// head is the keys of the first rows, for a failure's message.
func head(rs []schema.Row[s3.Object]) []string {
	var keys []string
	for _, r := range rs[:min(len(rs), 12)] {
		keys = append(keys, r.Key)
	}
	return keys
}

// checked reports that a walk restarted after k may read folder p, wholly
// before k: the folder where p's path leaves k's has a name that may have
// another Unicode spelling, so it and every folder below it are read to
// be checked.
func checked(k, p string) bool {
	at := 0
	for {
		i := strings.IndexByte(p[at:], '/')
		if i < 0 {
			return false
		}
		if !strings.HasPrefix(k, p[:at+i+1]) {
			return !tree.SpelledOnce(p[at : at+i+1])
		}
		at += i + 1
	}
}

// TestTreeRestartRespelledFolder: on a store that merges the Unicode
// spellings of a folder name (R2), a key added between a run and its
// resume can make the store answer for a folder after the last published
// key K under a spelling that sorts before K. A restarted walk that
// dropped every folder before K unread dropped that folder, and the key
// after K below it, present throughout, and committed without it. It
// reads instead, to check it, a folder before K whose name may have
// another spelling, and every folder below it, and stops on the key that
// does not start with its folder's bytes (protocol), as a first walk
// does: where the other spelling is a decomposed letter, where it is a
// rune of other bytes whose name is both NFC and NFD (the Kelvin sign for
// K), and where the two spellings part a level down.
func TestTreeRestartRespelledFolder(t *testing.T) {
	s3test.NoCredentials(t)
	for _, tc := range []struct {
		name          string
		after, hidden string // K, and the key after it that the added key hides
		added         string
	}{
		{"decomposed letter", "f/1", "\u00e9/b", "e\u0301/0"},
		{"Kelvin sign", "m", "\u212a/x", "K/!"},
		{"a level down", "m", "\u00e9/sub/x", "e\u0301/sub/!"},
		{"Kelvin sign in K's folder", "plain/m", "plain/\u212a/x", "plain/K/!"},
		// Two marks with no precomposed form, in either order: both NFC and
		// NFD, and canonically equivalent.
		{"marks reordered", "x\u031b\u0324", "x\u0323\u031b/b", "x\u031b\u0323/0"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			first := []string{"a/1", tc.after, tc.hidden}
			root := "s3://" + s3test.Name + "/"
			u := s3test.Serve(t, s3test.NewR2(first))
			full, _ := walkR2(t, u, root, 1000, 2, false, "")
			if len(full) != 3 || full[1].Key != tc.after || full[2].Key != tc.hidden {
				t.Fatalf("the first walk lists %d rows", len(full))
			}
			// Unchanged, the bucket's resume after K is the hidden key.
			if got, _ := walkR2(t, u, root, 1000, 2, true, tc.after); len(got) != 1 || got[0].Key != tc.hidden {
				t.Fatalf("the resume on the unchanged bucket lists %d rows", len(got))
			}
			// The other spelling is added: R2 now names the merged folder by
			// it, and its bytes sort before K.
			u = s3test.Serve(t, s3test.NewR2(append(slices.Clone(first), tc.added)))
			opt := s3.Options{Endpoint: u, PathStyle: true, Anonymous: true, Region: "us-east-1", Listing: s3.ListingTree, Workers: 2}
			inv, err := s3.Open(context.Background(), root, opt)
			if err != nil {
				t.Fatal(err)
			}
			o := inv.(*s3.OpenedTree)
			if err := o.Restart(tc.after); err != nil {
				t.Fatal(err)
			}
			l, err := inv.Bound().Prepare(bind.Env{Order: order.Options{Workers: 2, Budget: 64 << 20}})
			if err != nil {
				t.Fatal(err)
			}
			c := &rows{}
			if _, err := l.Run(context.Background(), c); !errors.Is(err, source.ErrProtocol) {
				t.Fatalf("the resume listed %d rows and ended %v: want a protocol stop, not a listing without %+q", len(c.rows), err, tc.hidden)
			}
			if v := o.Report().Stats.(*s3.Stats).Counters.Value("tree.resume_checked_folders"); v == 0 {
				t.Fatal("no folder was read to be checked")
			}
		})
	}
}

// TestTreeRestartChangedBucketRandom: whatever keys are added to an R2
// bucket between a walk and its restart after K, the restarted walk either
// stops (protocol) or lists every key after K that was there throughout,
// in order and with nothing at or before K (a key R2 replaced, as it
// replaces a key by an added one of the same NFC name, excepted). The keys
// are built from
// segments with several spellings (a composed and a decomposed letter, K
// and the Kelvin sign, ; and the Greek question mark, a Hangul syllable
// and its jamo), which R2 merges into one folder named by one of them.
func TestTreeRestartChangedBucketRandom(t *testing.T) {
	s3test.NoCredentials(t)
	segs := []string{"a", "m", "z", "sub", "K", "\u212a", "\u00e9", "e\u0301", ";", "\u037e", "\uac00", "\u1100\u1161", "k", "\u65e5"}
	rng := rand.New(rand.NewPCG(7, 11))
	key := func() string {
		var b strings.Builder
		for range 1 + rng.IntN(3) {
			b.WriteString(segs[rng.IntN(len(segs))])
			b.WriteByte('/')
		}
		b.WriteString(segs[rng.IntN(len(segs))])
		return b.String()
	}
	root := "s3://" + s3test.Name + "/"
	restart := func(u, after string) ([]string, error) {
		inv, err := s3.Open(context.Background(), root, s3.Options{Endpoint: u, PathStyle: true, Anonymous: true, Region: "us-east-1", Listing: s3.ListingTree, Workers: 4})
		if err != nil {
			t.Fatal(err)
		}
		if err := inv.(*s3.OpenedTree).Restart(after); err != nil {
			t.Fatal(err)
		}
		l, err := inv.Bound().Prepare(bind.Env{Order: order.Options{Workers: 4, Budget: 64 << 20}})
		if err != nil {
			t.Fatal(err)
		}
		c := &rows{}
		_, err = l.Run(context.Background(), c)
		var keys []string
		for _, r := range c.rows {
			keys = append(keys, r.Key)
		}
		return keys, err
	}
	iters := 250
	if testing.Short() {
		iters = 60
	}
	walked, stopped, listed := 0, 0, 0
	for it := 0; it < iters; it++ {
		set := map[string]bool{}
		for range 3 + rng.IntN(10) {
			set[key()] = true
		}
		// What R2 holds of them: one object per NFC name.
		f0 := s3test.NewR2(slices.Sorted(maps.Keys(set)))
		first := slices.Sorted(slices.Values(f0.Keys()))
		set = map[string]bool{}
		for _, x := range first {
			set[x] = true
		}
		u := s3test.Serve(t, f0)
		full, err := restart(u, "")
		if err != nil {
			continue // two spellings of a folder already: no walk lists it
		}
		if !slices.Equal(full, first) {
			t.Fatalf("keys %+q: the walk lists %+q", first, full)
		}
		walked++
		for range 4 {
			k := full[rng.IntN(len(full))]
			changed := slices.Clone(first)
			for range 1 + rng.IntN(3) {
				if a := key(); !set[a] {
					changed = append(changed, a)
				}
			}
			f := s3test.NewR2(changed)
			// R2 holds one object per NFC name: an added key of an existing
			// key's NFC name replaces it. The others are there throughout.
			throughout := map[string]bool{}
			for _, x := range f.Keys() {
				throughout[x] = set[x]
			}
			got, err := restart(s3test.Serve(t, f), k)
			what := fmt.Sprintf("keys %+q, after %+q, changed to %+q", first, k, changed)
			if err != nil {
				if !errors.Is(err, source.ErrProtocol) {
					t.Fatalf("%s: %v", what, err)
				}
				stopped++
				continue
			}
			listed++
			if !slices.IsSorted(got) || len(got) > 0 && got[0] <= k {
				t.Fatalf("%s: listed %+q, not in order after the key", what, got)
			}
			for _, x := range first {
				if x > k && throughout[x] && !slices.Contains(got, x) {
					t.Fatalf("%s: listed %+q without %+q, which was there throughout", what, got, x)
				}
			}
		}
	}
	if walked < iters/10 || stopped < 20 || listed < 20 {
		t.Fatalf("%d buckets walked, %d restarts stopped, %d listed: the test no longer reaches both outcomes", walked, stopped, listed)
	}
}
