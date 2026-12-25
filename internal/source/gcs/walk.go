// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcs

import (
	"context"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/reader/listing"
)

// walkWorkers is a walk's workers when the caller sets none: the
// command's default for an object store (--workers).
const walkWorkers = 64

// Walk lists w.Prefix for one walk (live.Store): a provider of its own
// over the source's client, on the range engine with no seed and no
// probes, so that a prefix that fits in one page is one request and only
// a larger one spreads, as idle workers ask for splits; one worker lists
// one continuation chain (Sequential). GCS lists names in byte order, so
// each range's keys are checked strictly ascending and apart from every
// other range's (live.Count). Its errors are classed as the source's
// other calls' are. A page whose client retries are exhausted fails the
// walk (FailExhausted): ErrUnavailable, not asked again for as long as
// ctx lives, unless w.RequeueExhausted asks it again until ctx ends.
func (l *Live) Walk(ctx context.Context, w live.Walk, sink live.Sink) error {
	workers := w.Workers
	if workers == 0 {
		workers = walkWorkers
	}

	p, err := New(ctx, Options{Bucket: l.bucket, Prefix: string(w.Prefix), Workers: workers, Client: l.client,
		Policy: keyrange.Policy{Sequential: workers == 1, FailExhausted: !w.RequeueExhausted}})
	if err != nil {
		return failure(ctx, err)
	}
	b, err := bind.Provider[Range, Object](p, &Schema)
	if err != nil {
		return err
	}

	if err := live.Count(ctx, b, order.Options{Workers: workers}, entries, sink); err != nil {
		return failure(ctx, err)
	}
	return nil
}

// entries are a range's rows as the contract's entries, an object each.
func entries(rows []Row) []listing.Entry {
	return live.Objects(rows, func(o *Object) (size, micros int64, class string) { return o.Size, o.Mtime, o.StorageClass })
}
