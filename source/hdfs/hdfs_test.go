// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"errors"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/source/hdfs/webhdfstest"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

// TestOpen: a namespace opened through its NameNodes pages, looks up and
// walks, and describes its first NameNode; an address opens it through
// source.Open. Options of the wrong form are refused.
func TestOpen(t *testing.T) {
	ns := webhdfstest.New(t, 2)
	for _, p := range []string{"/a/1", "/a/b/2", "/c"} {
		ns.Put(p, webhdfstest.File(1))
	}
	src, err := open(t.Context(), "emu", Options{NameNodes: ns.URLs(), User: "alice"}, ns.Client())
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()

	page, err := src.Page(t.Context(), listing.PageRequest{Prefix: []byte("a/"), Limit: 10})
	var keys []string
	for _, e := range page.Entries {
		keys = append(keys, string(e.Key))
	}
	if err != nil || strings.Join(keys, " ") != "a/1 a/b/" {
		t.Fatalf("page %q, %v", keys, err)
	}
	if r, err := src.Lookup(t.Context(), []byte("a/b")); err != nil || r.State != listing.LookupPresent || r.Entry.Kind != listing.KindDir {
		t.Fatalf("lookup %+v, %v", r, err)
	}
	sum, err := src.Walk(t.Context(), listing.WalkRequest{}, func(listing.WalkBatch) error { return nil })
	if err != nil || sum.Entries != 5 || !sum.Complete {
		t.Fatalf("walk %+v, %v", sum, err)
	}
	for _, r := range ns.Requests() {
		if r.Op != "JMX" && r.User != "alice" {
			t.Fatalf("%+v: not as alice", r)
		}
	}
	if d, err := src.Describe(t.Context()); err != nil || d.RequestURL.String() != ns.URLs()[0] {
		t.Fatalf("describe %+v, %v", d, err)
	}
	if u, err := source.RequestURL(t.Context(), "hdfs://emu", source.Options{HDFSNameNodes: ns.URLs()}); err != nil || u.String() != ns.URLs()[0] {
		t.Fatalf("request URL %v, %v", u, err)
	}
	// As Open parses them: a port, nothing after it, each address once.
	for _, nn := range [][]string{{""}, {"nn:9870"}, {"http://nn"}, {"http://nn:9870/webhdfs"}, {"http://nn:9870", "http://nn:9870/"}} {
		if u, err := source.RequestURL(t.Context(), "hdfs://emu", source.Options{HDFSNameNodes: nn}); !errors.Is(err, listing.ErrInvalidRequest) {
			t.Errorf("request URL of NameNodes %q: %v, %v; want listing.ErrInvalidRequest", nn, u, err)
		}
	}
	for _, o := range []Options{{}, {NameNodes: []string{"nn:9870"}}, {NameNodes: ns.URLs(), MaxRequests: -1}} {
		if _, err := open(t.Context(), "emu", o, ns.Client()); !errors.Is(err, listing.ErrInvalidRequest) {
			t.Errorf("%+v: %v, want listing.ErrInvalidRequest", o, err)
		}
	}
	if _, err := open(t.Context(), "n s", Options{NameNodes: ns.URLs()}, ns.Client()); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Errorf("a nameservice of the wrong form: %v", err)
	}
}
