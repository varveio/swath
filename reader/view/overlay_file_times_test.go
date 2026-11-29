// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"context"
	"testing"
	"time"

	"github.com/varveio/seekparquet/go/experimental/overlay"
	"github.com/varveio/swath/reader"
)

func TestOverlayFileTimesReadsSurvivingPhysicalFileRows(t *testing.T) {
	ctx := context.Background()
	older := time.UnixMicro(-200).UTC()
	retained := time.UnixMicro(-100).UTC()
	newer := time.UnixMicro(200).UTC()
	inv := open(t, write(t, fixture{id: reader.LocalV1, rows: []rec{
		{key: "d/", kind: "dir", modified: &newer},
		{key: "d/alias", kind: "file", modified: &retained, links: ptr[uint32](2), dev: ptr[uint64](1), inode: ptr[uint64](9)},
		{key: "d/file", kind: "file", modified: &retained, links: ptr[uint32](2), dev: ptr[uint64](1), inode: ptr[uint64](9)},
		{key: "d/old", kind: "file", modified: &older},
		{key: "d/removed", kind: "file", modified: &newer},
		{key: "d/symlink", kind: "symlink", modified: &newer},
		{key: "no-time/", kind: "dir"},
		{key: "no-time/file", kind: "file"},
	}}))
	at := time.Now().UTC()
	v := overlayReplace(t, overlay.View{Store: overlayMemory{}}, overlay.Range{}, "base", at)
	v = overlayReplace(t, v, overlay.Range{Start: []byte("d/removed"), End: []byte("d/removed\x00")}, "", at)
	listing, err := OpenOverlay(v, inv, func(context.Context, string) (*Inventory, func(), error) {
		return inv, nil, nil
	})
	if err != nil {
		t.Fatal(err)
	}

	got, complete, err := listing.FileTimes(ctx, []byte("d/"))
	if err != nil || !complete || got.Count != 3 || got.Newest == nil || !got.Newest.Equal(retained) {
		t.Fatalf("retained physical rows = %+v (complete %t), %v", got, complete, err)
	}
	got, complete, err = listing.FileTimes(ctx, []byte("no-time/"))
	if err != nil || !complete || got.Count != 1 || got.Newest != nil {
		t.Fatalf("missing file time = %+v (complete %t), %v", got, complete, err)
	}
}
