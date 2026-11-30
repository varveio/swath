// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcs

import (
	"context"
	"time"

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
	return l.walk(ctx, w, sink, nil)
}

// WalkRows is a walk of req.Prefix as a source.Source over l answers it,
// whose rows, every column a listing of the bucket writes, are also handed
// to rows, each batch's before the walk hands on its entries. rows is
// called concurrently from the walk's workers, and a batch's rows, their
// strings included, are the walk's again once it returns.
func (l *Live) WalkRows(ctx context.Context, req listing.WalkRequest, emit func(listing.WalkBatch) error, rows func([]Row)) (listing.WalkSummary, error) {
	return live.NewSource(rowWalk{Live: l, rows: rows}, false).Walk(ctx, req, emit)
}

// RefreshKind is how package refresh refreshes a key prefix of a listing
// of the bucket's live objects (live.Refreshable): through WalkRows; a
// GCS listing collects no optional column.
func (l *Live) RefreshKind() live.RefreshKind {
	return &live.ObjectRefresh[Object]{Schema: &Schema, SourceKind: "gcs", URIRoot: "gs://" + l.bucket, Container: l.bucket,
		Walk: func(columns []string) (live.RowWalk[Object], error) {
			if _, err := live.Collected(columns); err != nil {
				return nil, err
			}
			return l.WalkRows, nil
		}}
}

var _ live.Refreshable = (*Live)(nil)

// rowWalk is a store whose walk hands its rows to rows (WalkRows).
type rowWalk struct {
	*Live
	rows func([]Row)
}

func (r rowWalk) Walk(ctx context.Context, w live.Walk, sink live.Sink) error {
	return r.Live.walk(ctx, w, sink, r.rows)
}

// walk is Walk, which also hands its rows to rows unless it is nil.
func (l *Live) walk(ctx context.Context, w live.Walk, sink live.Sink, rows func([]Row)) error {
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

	toEntries := entries
	if rows != nil {
		toEntries = func(rs []Row) []listing.Entry {
			rows(rs)
			return entries(rs)
		}
	}
	if err := live.Count(ctx, b, order.Options{Workers: workers}, toEntries, sink); err != nil {
		return failure(ctx, err)
	}
	return nil
}

// entries are a range's rows as the contract's entries: an object each,
// its key copied, the values the row's own, which share the page's
// strings until the walk hands the batch back.
func entries(rows []Row) []listing.Entry {
	n := 0
	for i := range rows {
		n += len(rows[i].Key)
	}
	keys := make([]byte, 0, n)
	out := make([]listing.Entry, len(rows))
	sizes := make([]int64, len(rows))
	times := make([]time.Time, len(rows))
	classes := make([]string, len(rows))

	for i := range rows {
		o := &rows[i].Data
		at := len(keys)
		keys = append(keys, rows[i].Key...)
		sizes[i] = o.Size
		out[i] = listing.Entry{Key: keys[at:len(keys):len(keys)], Kind: listing.KindObject, Size: &sizes[i]}
		if o.Mtime != 0 {
			times[i] = time.UnixMicro(o.Mtime).UTC()
			out[i].LastModified = &times[i]
		}
		if o.StorageClass != "" {
			classes[i] = o.StorageClass
			out[i].StorageClass = &classes[i]
		}
	}
	return out
}
