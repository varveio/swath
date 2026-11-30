// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package azblob

import (
	"context"
	"fmt"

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
// over the source's client (New), admitted as the command's listing is,
// so a hierarchical namespace, or one that cannot be read, is
// listing.ErrUnsupported before any listing request, in v0.5.0-rc.1's
// words where the source was opened with Options.RefuseHNS. The provider's
// adapter serves each range in byte order, so each range's keys are
// checked strictly ascending and apart from every other range's
// (live.Count). One worker lists one continuation chain (Sequential). Its
// errors are classed as the source's other calls' are. A page or an
// admission call whose client retries are exhausted fails the walk
// (FailExhausted): ErrUnavailable, not asked again for as long as ctx
// lives, unless w.RequeueExhausted asks it again until ctx ends.
func (l *Live) Walk(ctx context.Context, w live.Walk, sink live.Sink) error {
	return l.walk(ctx, w, sink, Fetch{}, nil)
}

// Fetch names the optional columns a walk's rows hold, as Options'
// FetchMetadata, FetchTags and FetchImmutability do.
type Fetch struct {
	Metadata, Tags, Immutability bool
}

// WalkRows is a walk of req.Prefix as a source.Source over l answers it,
// whose rows, every column a listing of the container writes with fetch's
// optional columns, are also handed to rows, each batch's before the walk
// hands on its entries. rows is called concurrently from the walk's
// workers, and a batch's rows, their strings included, are the walk's
// again once it returns.
func (l *Live) WalkRows(ctx context.Context, req listing.WalkRequest, fetch Fetch, emit func(listing.WalkBatch) error, rows func([]Row)) (listing.WalkSummary, error) {
	return live.NewSource(rowWalk{Live: l, fetch: fetch, rows: rows}, false).Walk(ctx, req, emit)
}

// RefreshKind is how package refresh refreshes a key prefix of a listing
// of the container's current blobs (live.Refreshable): through WalkRows,
// with the metadata, tags and immutability columns the listing collected.
func (l *Live) RefreshKind() live.RefreshKind {
	return &live.ObjectRefresh[Object]{Schema: &Schema, SourceKind: "azure", URIRoot: "az://" + l.account + "/" + l.container, Container: l.container,
		Walk: func(columns []string) (live.RowWalk[Object], error) {
			got, err := live.Collected(columns, "metadata", "tags", "immutability_policy_until", "immutability_policy_mode", "legal_hold")
			if err != nil {
				return nil, err
			}
			f := Fetch{Metadata: got["metadata"], Tags: got["tags"], Immutability: got["legal_hold"]}
			if got["immutability_policy_until"] != f.Immutability || got["immutability_policy_mode"] != f.Immutability {
				return nil, fmt.Errorf("%w: the listing collected part of the immutability columns", live.ErrRefreshIncompatible)
			}
			return func(ctx context.Context, req listing.WalkRequest, emit func(listing.WalkBatch) error, rows func([]Row)) (listing.WalkSummary, error) {
				return l.WalkRows(ctx, req, f, emit, rows)
			}, nil
		}}
}

var _ live.Refreshable = (*Live)(nil)

// rowWalk is a store whose walk hands its rows to rows (WalkRows).
type rowWalk struct {
	*Live
	fetch Fetch
	rows  func([]Row)
}

func (r rowWalk) Walk(ctx context.Context, w live.Walk, sink live.Sink) error {
	return r.Live.walk(ctx, w, sink, r.fetch, r.rows)
}

// walk is Walk, with fetch's optional columns, which also hands its rows
// to rows unless it is nil.
func (l *Live) walk(ctx context.Context, w live.Walk, sink live.Sink, fetch Fetch, rows func([]Row)) error {
	workers := w.Workers
	if workers == 0 {
		workers = walkWorkers
	}

	p, err := New(ctx, Options{Account: l.account, Container: l.container, Prefix: string(w.Prefix), Workers: workers, Client: l.client,
		RefuseHNS: l.refuseHNS, FetchMetadata: fetch.Metadata, FetchTags: fetch.Tags, FetchImmutability: fetch.Immutability,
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

// entries are a range's rows as the contract's entries: a blob each, its
// key copied.
func entries(rows []Row) []listing.Entry {
	out := make([]listing.Entry, len(rows))
	for i := range rows {
		o := &rows[i].Data
		out[i] = object([]byte(rows[i].Key), o.Size, o.Mtime, o.AccessTier)
	}
	return out
}
