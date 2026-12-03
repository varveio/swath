// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package vercel

import (
	"context"
	"time"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader/listing"
)

// Walk lists w.Prefix for one walk (live.Store): Open's folder walk over
// the source's client, w.Workers folders at once (DefaultWorkers when 0).
// Each folder is read whole, checked and sorted before its rows are
// handed on, so each run of a folder's keys ascends whatever order
// Vercel lists in, and the runs are checked apart from one another
// (live.Count). A folder over the walk's staging bounds (OpenLive's
// options) is listing.ErrUnsupported, as asking again reads the same
// folder; any other error is classed as the source's
// other calls' are. A page whose client retries are exhausted fails the
// walk (Options.FailExhausted): ErrUnavailable, unless w.RequeueExhausted
// asks it again until ctx ends.
func (l *Live) Walk(ctx context.Context, w live.Walk, sink live.Sink) error {
	workers := w.Workers
	if workers == 0 {
		workers = DefaultWorkers()
	}

	o, err := Open(ctx, rootScheme+l.store+"/"+string(w.Prefix), Options{Workers: workers, Client: l.client, FailExhausted: !w.RequeueExhausted,
		FolderBytes: l.folderBytes, StagingBytes: l.stagingBytes})
	if err != nil {
		return failure(ctx, err)
	}
	if err := live.Count(ctx, o.Bound(), order.Options{Workers: workers}, entries, sink); err != nil {
		return failure(ctx, err)
	}
	return nil
}

// entries are a folder's rows as the contract's entries: an object each,
// its key copied, its upload time as its last-modified time.
func entries(rows []schema.Row[Object]) []listing.Entry {
	n := 0
	for i := range rows {
		n += len(rows[i].Key)
	}
	keys := make([]byte, 0, n)
	out := make([]listing.Entry, len(rows))
	sizes := make([]int64, len(rows))
	times := make([]time.Time, len(rows))

	for i := range rows {
		o := &rows[i].Data
		at := len(keys)
		keys = append(keys, rows[i].Key...)
		sizes[i], times[i] = o.Size, time.UnixMicro(o.UploadedAt).UTC()
		out[i] = listing.Entry{Key: keys[at:len(keys):len(keys)], Kind: listing.KindObject, Size: &sizes[i], LastModified: &times[i]}
	}
	return out
}
