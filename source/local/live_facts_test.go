// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin || windows

package local_test

import (
	"os"
	"path/filepath"
	"testing"
	"time"

	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source/local"
)

func TestLiveNativeTimes(t *testing.T) {
	dir := t.TempDir()
	path := filepath.Join(dir, "file")
	if err := os.WriteFile(path, nil, 0o644); err != nil {
		t.Fatal(err)
	}
	when := time.Unix(1_700_000_000, 123456700).UTC()
	if err := os.Chtimes(path, when, when); err != nil {
		t.Fatal(err)
	}
	info, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	want := info.ModTime().UTC()
	if want.Nanosecond()%1000 == 0 {
		t.Skipf("filesystem did not retain sub-microsecond mtime: set %s, read %s", when, want)
	}

	src := open(t, hold(t, dir))
	ctx := t.Context()
	check := func(where string, entry *listing.Entry) {
		t.Helper()
		if entry == nil || entry.LastModified == nil {
			t.Errorf("%s: missing modification time", where)
			return
		}
		if got := *entry.LastModified; got != want {
			t.Errorf("%s: modification time = %s (%s), want %s (UTC)", where, got.Format(time.RFC3339Nano), got.Location(), want.Format(time.RFC3339Nano))
		}
	}
	result, err := src.Lookup(ctx, []byte("file"))
	if err != nil || result.State != listing.LookupPresent {
		t.Fatalf("Lookup = %+v, %v", result, err)
	}
	check("Lookup", result.Entry)
	page, err := src.Page(ctx, listing.PageRequest{Limit: 10})
	if err != nil || len(page.Entries) != 1 {
		t.Fatalf("Page = %+v, %v", page, err)
	}
	check("Page", &page.Entries[0])

	summary, err := src.Walk(ctx, listing.WalkRequest{Workers: 1}, func(batch listing.WalkBatch) error {
		for i := range batch.Entries {
			check("Walk", &batch.Entries[i])
		}
		return nil
	})
	if err != nil || !summary.Complete || summary.Entries != 1 {
		t.Fatalf("Walk = %+v, %v", summary, err)
	}
}

func TestReadRootFacts(t *testing.T) {
	dir := t.TempDir()
	if err := os.WriteFile(filepath.Join(dir, "file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}

	root := hold(t, dir)
	src := open(t, root)
	page, err := src.Page(t.Context(), listing.PageRequest{Limit: 10})
	if err != nil || len(page.Entries) != 1 || page.Entries[0].Device == nil {
		t.Fatalf("Page = %+v, %v, want one entry with a device", page, err)
	}
	facts, err := local.ReadRootFacts(t.Context(), root)
	if err != nil {
		t.Fatal(err)
	}
	want := *page.Entries[0].Device
	if facts.Device == nil {
		t.Fatalf("root device is absent, want listed entry device %d", want)
	}
	if *facts.Device != want {
		t.Errorf("root device = %d, want listed entry device %d", *facts.Device, want)
	}
}
