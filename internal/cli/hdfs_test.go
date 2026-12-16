// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"errors"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/hdfs/webhdfstest"
)

// TestHDFSFlags: the flags reach the listing (every NameNode, the user),
// what HDFS cannot honor is refused before any request,
// and the registered source is the resumable directory walk.
func TestHDFSFlags(t *testing.T) {
	ns := webhdfstest.New(t, 2)
	ns.SetState(0, "standby")
	ns.SetState(1, "observer")
	ns.Put("/d/f", webhdfstest.File(1))
	hdfs.CommandHTTPClient = ns.Client()
	t.Cleanup(func() { hdfs.CommandHTTPClient = nil })
	nns := []string{"--hdfs-namenode", ns.URLs()[0], "--hdfs-namenode", ns.URLs()[1]}

	for _, args := range [][]string{
		nil, {"--anonymous"}, {"--endpoint-url=http://example.com"}, {"--all-versions"},
		{"--sequential"}, {"--no-seed"}, {"--structure=off"}, {"--slow-split"}, {"--max-keys=1"},
		{"--seed-from-tile-pages=1"}, {"--seed-from-window-rows=1"}, {"--trace=/tmp/unused"},
	} {
		if args != nil {
			args = append(args, nns...)
		}
		src, err := openArgs(t, "hdfs://emu/d", true, nil, args...)
		if src != nil || !errors.Is(err, source.ErrUnsupported) {
			t.Errorf("%v: source %T error %v", args, src, err)
		}
	}
	if len(ns.Requests()) != 0 {
		t.Fatalf("a refused listing sent requests: %+v", ns.Requests())
	}

	src, err := openArgs(t, "hdfs://emu/d", false, nil, append(nns, "--hdfs-user", "etl")...)
	if err != nil {
		t.Fatal(err)
	}
	f := factory(t, "hdfs://emu")
	if f.Workers == nil || f.Workers() != 4 {
		t.Fatal("the HDFS factory should default to four workers")
	}
	if f.CheckFilter(nil, &filter.Spec{StorageClasses: []string{"STANDARD"}}) == nil || f.CheckFilter(nil, &filter.Spec{}) != nil {
		t.Fatal("--storage-class is not refused alone")
	}
	if cp := src.(source.Capable).Capabilities(); cp != (source.Capabilities{Resume: true, Seek: source.SeekTokenOnly, Order: source.OrderNone}) {
		t.Fatalf("capabilities %+v", cp)
	}
	if loc := src.Locator(); loc != (source.Locator{Kind: "hdfs", Root: "hdfs://emu/d/", Container: "emu"}) {
		t.Fatalf("locator %+v", loc)
	}
	if _, ok := src.(source.Resumable); !ok {
		t.Fatal("the registered source does not restart: a resume could not continue it")
	}
	// The root's status was read from the observer, the first NameNode
	// that is not a standby, as etl.
	var seen []string
	for _, r := range ns.Requests() {
		if r.Op != "JMX" {
			seen = append(seen, strings.Join([]string{r.Op, r.Path, r.User}, " "))
			if r.NameNode != 1 || r.User != "etl" {
				t.Errorf("request %+v: want the observer, as etl", r)
			}
		}
	}
	if len(seen) != 1 || seen[0] != "GETFILESTATUS /d etl" {
		t.Fatalf("requests %q", seen)
	}
}
