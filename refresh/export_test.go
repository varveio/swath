// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"context"
	"time"

	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/reader"
)

// What tests set: the reader's limits a new manifest must keep to, the
// size parts are cut at, and what is told each listing's order account.
var (
	ManifestLimits    = &manifestLimits
	PartSize          = &partSize
	Ordered           = &ordered
	BeforePruneRemove = &beforePruneRemove
	MaxUnreadListed   = &maxUnreadListed
	MaxUnreadBytes    = &maxUnreadBytes
)

// OrderStats is the order stage's account of a listing.
type OrderStats = order.Stats

// VersionWithPlace is what a snapshot of base records of the ranges a
// refresh of prefix replaces, its rows replaced by none, when the walked
// range's one place is u (newVersion): a place no reader may refuse.
func VersionWithPlace(ctx context.Context, base *reader.Dataset, prefix string, u reader.Unread) ([]reader.RefreshedRange, error) {
	at := time.Now().UTC().Truncate(time.Microsecond)
	var dated []datedRange
	for _, kr := range entryKeys.replaced(prefix) {
		dated = append(dated, datedRange{keyRange: kr, window: window{at, at}})
	}
	dated[len(dated)-1].gaps = gaps{list: []reader.Unread{u}, count: 1}
	var ranges []reader.RefreshedRange
	for _, d := range dated {
		ranges = append(ranges, d.recorded())
	}
	_, _, replaced, err := newVersion(ctx, base, nil, ranges, entryKeys, at)
	return replaced, err
}
