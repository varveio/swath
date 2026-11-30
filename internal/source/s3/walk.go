// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"fmt"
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
// one continuation chain (Sequential). An object listed without a size is
// listing.ErrInvalidPage, and each range's keys are checked strictly
// ascending and apart from every other range's (live.Count). Its errors
// are classed as the source's other calls' are. A page whose client
// retries are exhausted fails the walk (FailExhausted): ErrUnavailable,
// not asked again for as long as ctx lives, unless w.RequeueExhausted
// asks it again until ctx ends.
//
// On a Cloudflare R2 endpoint a walk is refused (listing.ErrUnsupported):
// R2 does not list keys in byte order, so the range engine could miss
// keys without an error, and the folder walk (Tree) is not offered to a
// live walk yet.
func (l *Live) Walk(ctx context.Context, w live.Walk, sink live.Sink) error {
	return l.walk(ctx, w, sink, false, nil)
}

// WalkRows is a walk of req.Prefix as a source.Source over l answers it,
// whose rows, every column a listing of the bucket writes (the owner's
// when fetchOwner, as --s3-fetch-owner lists them), are also handed to
// rows, each batch's before the walk hands on its entries. rows is called
// concurrently from the walk's workers, and a batch's rows, their strings
// included, are the walk's again once it returns.
func (l *Live) WalkRows(ctx context.Context, req listing.WalkRequest, fetchOwner bool, emit func(listing.WalkBatch) error, rows func([]Row)) (listing.WalkSummary, error) {
	return live.NewSource(rowWalk{Live: l, fetchOwner: fetchOwner, rows: rows}, false).Walk(ctx, req, emit)
}

// RefreshKind is how package refresh refreshes a key prefix of a listing
// of the bucket's current objects (live.Refreshable): through WalkRows,
// with the owner when the listing collected owner_id and
// owner_display_name.
func (l *Live) RefreshKind() live.RefreshKind {
	return &live.ObjectRefresh[Object]{Schema: &Schema, SourceKind: "s3", URIRoot: "s3://" + l.bucket, Container: l.bucket,
		Walk: func(columns []string) (live.RowWalk[Object], error) {
			got, err := live.Collected(columns, "owner_id", "owner_display_name")
			if err != nil {
				return nil, err
			}
			owner := got["owner_id"]
			if got["owner_display_name"] != owner {
				return nil, fmt.Errorf("%w: the listing collected one owner column", live.ErrRefreshIncompatible)
			}
			return func(ctx context.Context, req listing.WalkRequest, emit func(listing.WalkBatch) error, rows func([]Row)) (listing.WalkSummary, error) {
				return l.WalkRows(ctx, req, owner, emit, rows)
			}, nil
		}}
}

var _ live.Refreshable = (*Live)(nil)

// rowWalk is a store whose walk hands its rows to rows (WalkRows).
type rowWalk struct {
	*Live
	fetchOwner bool
	rows       func([]Row)
}

func (r rowWalk) Walk(ctx context.Context, w live.Walk, sink live.Sink) error {
	return r.Live.walk(ctx, w, sink, r.fetchOwner, r.rows)
}

// walk is Walk, listing the owner when fetchOwner, which also hands its
// rows to rows unless it is nil.
func (l *Live) walk(ctx context.Context, w live.Walk, sink live.Sink, fetchOwner bool, rows func([]Row)) error {
	if l.r2 {
		return errR2Walk
	}
	workers := w.Workers
	if workers == 0 {
		workers = walkWorkers
	}

	p, err := New(ctx, Options{Bucket: l.bucket, Prefix: string(w.Prefix), Workers: workers, Client: l.client, NeedSize: true, FetchOwner: fetchOwner,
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

// errR2Walk refuses a live walk of a Cloudflare R2 bucket.
var errR2Walk = fmt.Errorf("%w: a walk of a Cloudflare R2 bucket: R2 does not list keys in byte order, so a walk by key ranges could miss keys without an error", listing.ErrUnsupported)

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
