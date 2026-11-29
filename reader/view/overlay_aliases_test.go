// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"context"
	"errors"
	"testing"
	"time"

	"github.com/varveio/seekparquet/go/experimental/overlay"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/du"
	"github.com/varveio/swath/reader/listing"
)

func TestOverlayAliasMeasuresStayWithinRequestedScope(t *testing.T) {
	old := rec{key: "a/older", kind: "file", size: ptr[int64](19), alloc: ptr[int64](8192), modified: ptr(time.Unix(5, 0).UTC()), links: ptr[uint32](2), dev: ptr[uint64](1), inode: ptr[uint64](7)}
	fresh := old
	fresh.key, fresh.size, fresh.alloc, fresh.modified, fresh.links = "z/newer", ptr[int64](3), ptr[int64](512), ptr(time.Unix(-7, 0).UTC()), ptr[uint32](1)
	single := old
	single.key, single.inode, single.links = "a/ordinary", ptr[uint64](8), ptr[uint32](1)
	other := single
	other.key, other.size = "z/ordinary", ptr[int64](13)
	before := open(t, write(t, fixture{id: reader.LocalV1, rows: []rec{old, single}}))
	added := open(t, write(t, fixture{id: reader.LocalV1, rows: []rec{fresh, other}}))
	initial := overlayReplace(t, overlay.View{Store: overlayMemory{}}, overlay.Range{}, "old", base)
	openVersion := func(t *testing.T, finish time.Time) *Overlay {
		t.Helper()
		v := overlayReplace(t, initial, overlay.Range{Start: []byte("z/"), End: []byte("z0")}, "new", finish)
		o, err := OpenOverlay(v, before, func(_ context.Context, source string) (*Inventory, func(), error) {
			if source == "old" {
				return before, nil, nil
			}
			return added, nil, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		return o.WithAliasMeasurements()
	}
	tally := func(t *testing.T, o *Overlay, prefix string, include func([]byte) (bool, error)) (du.Totals, error) {
		t.Helper()
		sum, err := du.New(du.Options{Prefixes: []string{prefix}})
		if err != nil {
			t.Fatal(err)
		}
		_, err = o.WalkMeasure(t.Context(), listing.WalkRequest{Prefix: []byte(prefix), Workers: 1}, 10, include, func(b listing.WalkBatch) error {
			var entries []listing.Entry
			for _, e := range b.Entries {
				if include != nil {
					ok, err := include(e.Key)
					if err != nil {
						return err
					}
					if !ok {
						continue
					}
				}
				entries = append(entries, e)
			}
			return sum.Add(entries)
		})
		return sum.Result()[0], err
	}
	o := openVersion(t, base.Add(time.Hour))
	for _, tc := range []struct {
		prefix                 string
		count, size, allocated int64
	}{{"", 3, 35, 16896}, {"a/", 2, 38, 16384}, {"z/", 2, 16, 8704}} {
		sum, err := tally(t, o, tc.prefix, nil)
		if err != nil || sum.Files != tc.count || sum.Size != tc.size || sum.Allocated != tc.allocated {
			t.Fatalf("scope %q = %+v, %v", tc.prefix, sum, err)
		}
	}
	stats, err := o.AliasStats(t.Context(), nil, 10, nil)
	if err != nil || stats == nil {
		t.Fatalf("missing shared identity: %v", err)
	}
	raw, err := o.Lookup(t.Context(), []byte("a/older"))
	if err != nil || raw.Entry == nil || *raw.Entry.Size != 19 {
		t.Fatalf("older raw stat changed: %+v %v", raw, err)
	}
	ag := stats.ForTally(*raw.Entry)
	if *ag.Size != 3 || !ag.LastModified.Equal(*fresh.modified) {
		t.Fatalf("newer acquisition should shrink size and lower mtime: %+v", ag)
	}
	olderFolder := stats.ForFolder(*raw.Entry, "a/", false)
	if *olderFolder.Size != 19 || !olderFolder.LastModified.Equal(*old.modified) {
		t.Fatalf("nested folder borrowed a newer sibling: %+v", olderFolder)
	}
	tieStats, err := openVersion(t, base).AliasStats(t.Context(), nil, 10, nil)
	if err != nil {
		t.Fatal(err)
	}
	freshRow, err := o.Lookup(t.Context(), []byte("z/newer"))
	if err != nil || freshRow.Entry == nil {
		t.Fatalf("newer raw name: %+v %v", freshRow, err)
	}
	if *tieStats.ForTally(*freshRow.Entry).Size != 19 || *tieStats.ForFolder(*freshRow.Entry, "z/", false).Size != 3 {
		t.Fatal("a tied parent chooses its smallest name; its child retains its own observation")
	}
	tied, err := tally(t, openVersion(t, base), "", nil)
	if err != nil || tied.Size != 51 {
		t.Fatalf("tied acquisitions = %+v, %v; want smallest-name stat", tied, err)
	}
	filtered, err := tally(t, o, "", func(key []byte) (bool, error) { return string(key) != "z/newer", nil })
	if err != nil || filtered.Size != 51 {
		t.Fatalf("excluded newer alias changed result: %+v %v", filtered, err)
	}
	t.Run("identity and scope retention limits", func(t *testing.T) {
		if _, err := o.AliasStats(t.Context(), nil, 1, nil); !errors.Is(err, du.ErrInodeLimit) {
			t.Fatal("two matching names exceeded the one-name budget")
		}
		if _, err := o.AliasStats(t.Context(), nil, 2, nil); !errors.Is(err, du.ErrInodeLimit) {
			t.Fatalf("directory index limit returned %v", err)
		}
	})
	t.Run("nonregular identity collision", func(t *testing.T) {
		link := fresh
		link.kind = "symlink"
		link.links = ptr[uint32](3)
		patch := open(t, write(t, fixture{id: reader.LocalV1, rows: []rec{link}}))
		v := overlayReplace(t, initial, overlay.Range{Start: []byte("z/"), End: []byte("z0")}, "link", base.Add(time.Hour))
		candidate, err := OpenOverlay(v, before, func(_ context.Context, id string) (*Inventory, func(), error) {
			if id == "link" {
				return patch, nil, nil
			}
			return before, nil, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		stats, err := candidate.WithAliasMeasurements().AliasStats(t.Context(), nil, 10, nil)
		if err != nil || stats != nil {
			t.Fatalf("symlink supplied a regular file identity: %+v, %v", stats, err)
		}
	})

	t.Run("newer null metadata remains unknown", func(t *testing.T) {
		missing := fresh
		missing.size, missing.modified, missing.alloc = nil, nil, nil
		patch := open(t, write(t, fixture{id: reader.LocalV1, rows: []rec{missing}}))
		v := overlayReplace(t, initial, overlay.Range{Start: []byte("z/"), End: []byte("z0")}, "missing", base.Add(time.Hour))
		candidate, err := OpenOverlay(v, before, func(_ context.Context, id string) (*Inventory, func(), error) {
			if id == "missing" {
				return patch, nil, nil
			}
			return before, nil, nil
		})
		if err != nil {
			t.Fatal(err)
		}
		stats, err := candidate.WithAliasMeasurements().AliasStats(t.Context(), nil, 10, nil)
		if err != nil {
			t.Fatal(err)
		}
		got := stats.ForTally(*raw.Entry)
		if got.Size != nil || got.AllocatedBytes != nil || got.LastModified != nil {
			t.Fatalf("unknown newer metadata filled by old values: %+v", got)
		}
	})

	failure := errors.New("boundary failed")
	_, err = o.AliasStats(t.Context(), nil, 10, func([]byte) (bool, error) { return false, failure })
	if !errors.Is(err, failure) {
		t.Fatalf("boundary error = %v", err)
	}
}
