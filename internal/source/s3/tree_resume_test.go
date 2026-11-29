// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3_test

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"testing"

	"golang.org/x/text/unicode/norm"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/shapes"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/s3"
	"github.com/varveio/swath/internal/source/s3/s3test"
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
					// A folder before the key is read only when its name has
					// another Unicode spelling, for the checks alone.
					name := p[strings.LastIndexByte(strings.TrimSuffix(p, "/"), '/')+1:]
					respelled := !norm.NFC.IsNormalString(name) || !norm.NFD.IsNormalString(name)
					if q.Has("start-after") || q.Get("delimiter") != "/" || !strings.HasPrefix(k, p) && p < k && !respelled {
						t.Fatalf("%s: request %v: a restarted walk sends no start-after, always the delimiter, and lists no folder wholly before the key but one whose name has another spelling", what, q)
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

// TestTreeRestartRespelledFolder: on a store that merges the Unicode
// spellings of a folder name (R2), a key added between a run and its
// resume can make the store answer for a folder after the last published
// key under a spelling that sorts before it. The restarted walk reads a
// folder before the key whose name has another spelling, and stops on the
// key that does not start with it (protocol), as a first walk does; it
// dropped the folder unread, and the untouched key after K with it, and
// the resume committed without that key.
func TestTreeRestartRespelledFolder(t *testing.T) {
	s3test.NoCredentials(t)
	first := []string{"a/1", "f/1", "\u00e9/b"}
	u := s3test.Serve(t, s3test.NewR2(first))
	full, _ := walkR2(t, u, "s3://"+s3test.Name+"/", 1000, 2, false, "")
	if len(full) != 3 || full[1].Key != "f/1" || full[2].Key != "\u00e9/b" {
		t.Fatalf("the first walk lists %d rows", len(full))
	}
	// Unchanged, the bucket's resume after f/1 is the composed folder's key.
	if got, _ := walkR2(t, u, "s3://"+s3test.Name+"/", 1000, 2, true, "f/1"); len(got) != 1 || got[0].Key != "\u00e9/b" {
		t.Fatalf("the resume on the unchanged bucket lists %d rows", len(got))
	}
	// A decomposed spelling of the folder is added: R2 now names the merged
	// folder by it, and its bytes sort before f/1.
	u = s3test.Serve(t, s3test.NewR2(append(slices.Clone(first), "e\u0301/0")))
	opt := s3.Options{Endpoint: u, PathStyle: true, Anonymous: true, Region: "us-east-1", Listing: s3.ListingTree, Workers: 2}
	inv, err := s3.Open(context.Background(), "s3://"+s3test.Name+"/", opt)
	if err != nil {
		t.Fatal(err)
	}
	o := inv.(*s3.OpenedTree)
	if err := o.Restart("f/1"); err != nil {
		t.Fatal(err)
	}
	l, err := inv.Bound().Prepare(bind.Env{Order: order.Options{Workers: 2, Budget: 64 << 20}})
	if err != nil {
		t.Fatal(err)
	}
	c := &rows{}
	if _, err := l.Run(context.Background(), c); !errors.Is(err, source.ErrProtocol) {
		t.Fatalf("the resume listed %d rows and ended %v: want a protocol stop, not a listing without the key after f/1", len(c.rows), err)
	}
	if v := o.Report().Stats.(*s3.Stats).Counters.Value("tree.resume_checked_folders"); v != 1 {
		t.Fatalf("%d folders read for their checks, want 1", v)
	}
}
