// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"errors"
	"testing"

	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs"
)

const hdfsNN = "--hdfs-namenode=http://nn1.example.com:9870"

func TestHDFSFlags(t *testing.T) {
	t.Setenv(hdfs.TokenEnv, "")
	t.Setenv(hdfs.UserEnv, "alice")
	for _, args := range [][]string{
		{}, {hdfsNN, "--anonymous"}, {hdfsNN, "--endpoint-url=http://example.com"}, {hdfsNN, "--all-versions"},
		{hdfsNN, "--sequential"}, {hdfsNN, "--page-size=2"}, {hdfsNN, "--no-seed"}, {hdfsNN, "--structure=off"}, {hdfsNN, "--slow-split"}, {hdfsNN, "--max-keys=1"},
		{hdfsNN, "--seed-from-tile-pages=1"}, {hdfsNN, "--seed-from-window-rows=1"}, {hdfsNN, "--trace=/tmp/unused"},
	} {
		if src, err := openArgs(t, "hdfs://ns1/a", true, nil, args...); src != nil || !errors.Is(err, source.ErrUnsupported) {
			t.Errorf("%v: source %T error %v", args, src, err)
		}
	}
	src, err := openArgs(t, "hdfs://ns1/a", false, nil, hdfsNN, "--hdfs-namenode=http://nn2.example.com:9870", "--request-rate=5")
	if err != nil {
		t.Fatal(err)
	}
	if loc := src.Locator(); loc != (source.Locator{Kind: "hdfs", Root: "hdfs://ns1/a/", Container: "ns1"}) {
		t.Errorf("locator %+v", loc)
	}
	if cp := src.(source.Capable).Capabilities(); cp != (source.Capabilities{Resume: true, Seek: source.SeekTokenOnly, Order: source.OrderNone}) {
		t.Errorf("capabilities %+v", cp)
	}
	if got := src.(source.Requested).Requests().Limit; got != 1 {
		t.Errorf("limiter of %d permits, want the worker's", got)
	}
	if nn := src.(source.Reporter).Report().Stats.(*hdfs.Stats).NameNodes; len(nn) != 2 {
		t.Errorf("NameNodes %v", nn)
	}
	classes := filter.Spec{StorageClasses: []string{"HOT"}}
	if err := checkHDFSFilter(nil, &classes); err == nil {
		t.Error("--storage-class is taken")
	}
}
