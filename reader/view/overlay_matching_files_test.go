// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"context"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/seekparquet/go/experimental/overlay"
	"github.com/varveio/swath/reader"
)

func TestOverlayMatchingFilesChecksActualIDsAndDeclinesPartialAnswers(t *testing.T) {
	rows := []rec{
		{key: "a", kind: "file", links: ptr[uint32](2), dev: ptr[uint64](3), inode: ptr[uint64](5)},
		{key: "b", kind: "file", links: ptr[uint32](1), dev: ptr[uint64](3), inode: ptr[uint64](5)},
		{key: "c", kind: "file", links: ptr[uint32](2), dev: ptr[uint64](9), inode: ptr[uint64](5)},
	}
	base := open(t, write(t, fixture{id: reader.LocalV1, rows: rows}))
	at := time.Unix(3, 0).UTC()
	version := overlayReplace(t, overlay.View{Store: overlayMemory{}}, overlay.Range{}, "base", at)
	o, err := OpenOverlay(version, base, func(context.Context, string) (*Inventory, func(), error) { return base, nil, nil })
	if err != nil {
		t.Fatal(err)
	}
	wanted := map[FileIdentity]struct{}{{Device: 3, Inode: 5}: {}}
	selections := []seekparquet.Selection{{}}
	for _, limits := range [][2]int{{1, 100}, {3, 1}} {
		got, ok, err := o.AcquiredRows(t.Context(), selections, wanted, limits[0], limits[1])
		if err != nil || ok || len(got) != 0 {
			t.Fatalf("limits %v: rows %+v, complete %t, error %v; want incomplete and empty", limits, got, ok, err)
		}
	}
	got, ok, err := o.AcquiredRows(t.Context(), selections, wanted, 2, 2)
	if err != nil || !ok || len(got) != 2 || string(got[0].Entry.Key) != "a" || string(got[1].Entry.Key) != "b" ||
		*got[1].Entry.Links != 1 || got[1].Source != "base" || !got[1].Finished.Equal(at) {
		t.Fatalf("bounded matches = %+v, complete %t, error %v", got, ok, err)
	}
	_, bound, ok, err := o.AcquiredRowsWithLinkBound(t.Context(), selections, wanted, 2, 2)
	if err != nil || !ok || bound != 2 {
		t.Fatalf("link bound = %d, complete %t, error %v; want both linked rows, including the unmatched device", bound, ok, err)
	}

}
