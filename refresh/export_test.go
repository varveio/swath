// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import "github.com/varveio/swath/internal/order"

// What tests set: the reader's limits a new manifest must keep to, the
// size parts are cut at, and what is told each listing's order account.
var (
	ManifestLimits    = &manifestLimits
	PartSize          = &partSize
	Ordered           = &ordered
	BeforePruneRemove = &beforePruneRemove
)

// OrderStats is the order stage's account of a listing.
type OrderStats = order.Stats
