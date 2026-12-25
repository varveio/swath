// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"time"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/order"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/reader/listing"
)

// walkWorkers is a walk's workers when the caller sets none: the
// command's default for an object store (--workers).
const walkWorkers = 64

// Walk lists w.Prefix for one walk (live.Store): Open's listing over the
// source's client, as the options the bucket was opened with choose it
// (OpenListing), so that a store whose listing is not in byte order
// (Cloudflare R2, named by its endpoint or by Options.Compat) is walked
// folder by folder (OpenedTree) and any other by key ranges.
//
// By key ranges, the range engine has no seed and no probes, so that a
// prefix that fits in one page is one request and only a larger one
// spreads, as idle workers ask for splits; one worker lists one
// continuation chain (Sequential). Folder by folder, each folder is read
// whole by continuation tokens and sorted, and its child folders are
// listed by as many workers as are free; one worker reads one folder at a
// time. A folder that would hold more than the folder walk's bounds allow
// (tree.FolderLimitError) is listing.ErrUnsupported (classed).
//
// An object listed without a size is listing.ErrInvalidPage, and each
// range's keys (a folder's, between its child folders) are checked
// strictly ascending and apart from every other range's (live.Count). Its
// errors are classed as the source's other calls' are. A page whose
// client retries are exhausted fails the walk (FailExhausted):
// ErrUnavailable, not asked again for as long as ctx lives, unless
// w.RequeueExhausted asks it again until ctx ends.
func (l *Live) Walk(ctx context.Context, w live.Walk, sink live.Sink) error {
	workers := w.Workers
	if workers == 0 {
		workers = walkWorkers
	}

	opt := l.opt
	opt.Client, opt.Workers, opt.NeedSize, opt.Policy = l.client, workers, true, keyrange.Policy{FailExhausted: !w.RequeueExhausted}
	walk, _, err := opt.listing()
	if err != nil {
		return failure(ctx, err)
	}
	// One worker lists one continuation chain by key ranges; the folder
	// walk takes no range-engine control (treeRefusal), and one worker
	// reads one folder at a time there.
	opt.Policy.Sequential = !walk && workers == 1

	o, err := Open(ctx, "s3://"+l.bucket+"/"+string(w.Prefix), opt)
	if err != nil {
		return failure(ctx, err)
	}
	if err := live.Count(ctx, o.Bound(), order.Options{Workers: workers}, entries, sink); err != nil {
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
