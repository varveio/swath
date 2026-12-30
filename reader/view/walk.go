// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"context"
	"runtime"
	"sync"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader/listing"
)

// Walk hands emit every entry at or under req.Prefix, as package listing
// states, and then, in one batch, the places refreshed ranges record that
// their reads could not read and that leave out keys under req.Prefix
// (Inventory.Gaps), a place above it as req.Prefix's own. With
// req.Workers above 1 (zero selects GOMAXPROCS) SeekParquet scans shards
// of the range in parallel, and the walk hands their batches to emit one
// at a time, from the goroutine that called Walk; with req.ConcurrentEmit
// as well, each shard's worker hands its own batches to emit, several at
// once.
//
// A hierarchical directory prefix the inventory has as another kind, or
// below a symbolic link, is ErrNotDirectory; one with no row and nothing
// under it is ErrNotFound when it proves the absence, and an empty walk
// otherwise.
func (inv *Inventory) Walk(ctx context.Context, req listing.WalkRequest, emit func(listing.WalkBatch) error) (listing.WalkSummary, error) {
	if err := inv.checkWalk(req, emit); err != nil {
		return listing.WalkSummary{}, err
	}
	if !inv.inScope(req.Prefix) {
		return listing.WalkSummary{}, errOutOfScope
	}

	w := walker{inv: inv, emit: emit}
	err := w.run(ctx, req)
	// A scan can end without error after emit failed: SeekParquet takes
	// emit's seekparquet.Stop for the end of its scan.
	if err == nil && w.emitErr == nil && w.entries == 0 && inv.directoryPrefix(req.Prefix) {
		err = inv.missingDirectory(ctx, req.Prefix, inv.rows)
	}
	if err == nil && w.emitErr == nil {
		err = w.unread(inv.unreadAt(req.Prefix))
	}

	res := listing.WalkSummary{Entries: w.entries, Unread: w.unreadCount, Evidence: inv.evidenceOver(req.Prefix, prefixRange(req.Prefix))}
	switch {
	case w.emitErr != nil:
		return res, w.emitErr
	case ctx.Err() != nil:
		return res, ctx.Err()
	case err != nil:
		return res, failed(ctx, err)
	}
	res.Complete = inv.proves(req.Prefix, true)
	return res, nil
}

func (inv *Inventory) checkWalk(req listing.WalkRequest, emit func(listing.WalkBatch) error) error {
	if err := inv.checkPrefix(req.Prefix); err != nil {
		return err
	}
	switch {
	case emit == nil:
		return invalid("no emit callback")
	case req.Workers < 0:
		return invalid("a negative number of workers")
	}
	return nil
}

// walker is one Walk: what it handed emit.
type walker struct {
	inv  *Inventory
	emit func(listing.WalkBatch) error
	// mu guards entries and emitErr, which hand updates from each shard's
	// worker in a walk of concurrent emits.
	mu sync.Mutex
	// entries counts the entries handed to emit, unreadCount the Unread.
	entries, unreadCount int64
	// emitErr is the first error emit returned.
	emitErr error
}

// run walks req.Prefix as req asks: in parallel shards when it sets
// workers, else in key order.
func (w *walker) run(ctx context.Context, req listing.WalkRequest) error {
	workers := req.Workers
	if workers == 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	if workers > 1 && req.ConcurrentEmit {
		return w.concurrent(ctx, req.Prefix, workers)
	}
	if workers > 1 {
		return w.parallel(ctx, req.Prefix, workers)
	}
	return w.scan(ctx, req.Prefix)
}

// hand gives emit a batch of entries, unless emit has already failed, and
// returns emit's first error: in a walk of concurrent emits, a worker
// whose own call succeeded stops once another's has failed. Calls already
// past the check may still run when one fails.
func (w *walker) hand(entries []listing.Entry) error {
	if len(entries) == 0 {
		return nil
	}
	w.mu.Lock()
	failed := w.emitErr
	w.mu.Unlock()
	if failed != nil {
		return failed
	}

	err := w.emit(listing.WalkBatch{Entries: entries})
	w.mu.Lock()
	defer w.mu.Unlock()
	if err != nil {
		if w.emitErr == nil {
			w.emitErr = err
		}
		return w.emitErr
	}
	w.entries += int64(len(entries))
	return w.emitErr
}

// unread gives emit a batch of places that were not read.
func (w *walker) unread(us []listing.Unread) error {
	if len(us) == 0 {
		return nil
	}
	if err := w.emit(listing.WalkBatch{Unread: us}); err != nil {
		w.emitErr = err
		return err
	}
	w.unreadCount += int64(len(us))
	return nil
}

// scan hands emit the rows under prefix, in key order.
func (w *walker) scan(ctx context.Context, prefix []byte) error {
	d := decoder{rows: w.inv.rows, slab: &slab{}}
	var batch []listing.Entry
	q := seekparquet.Query{Selection: seekparquet.Selection{Span: seekparquet.PrefixSpan(prefix)}, Columns: w.inv.rows.columns}
	return w.inv.sp.Scan(ctx, q, nil, func(b *seekparquet.Batch) error {
		var err error
		if batch, err = d.batchEntries(b, batch); err != nil {
			return err
		}
		return w.hand(batch)
	})
}

// parallel hands emit the rows under prefix as workers scan them: each
// worker decodes its batch and waits while the walk's goroutine hands it
// to emit, so that the batch stays valid until emit returns.
func (w *walker) parallel(ctx context.Context, prefix []byte, workers int) error {
	plan, err := w.inv.sp.Plan(ctx, []seekparquet.Selection{{Span: seekparquet.PrefixSpan(prefix)}}, w.inv.rows.columns, nil)
	if err != nil {
		return err
	}

	type handoff struct {
		entries []listing.Entry
		done    chan error
	}
	type buffer struct {
		d       decoder
		entries []listing.Entry
		done    chan error
	}
	buffers := sync.Pool{New: func() any {
		return &buffer{d: decoder{rows: w.inv.rows, slab: &slab{}}, done: make(chan error, 1)}
	}}
	queue := make(chan handoff)
	scanned := make(chan error, 1)
	go func() {
		defer close(queue)
		scanned <- plan.ScanParallel(ctx, workers, nil, func(b *seekparquet.Batch) error {
			buf := buffers.Get().(*buffer)
			defer buffers.Put(buf)
			var err error
			if buf.entries, err = buf.d.batchEntries(b, buf.entries); err != nil {
				return err
			}
			queue <- handoff{entries: buf.entries, done: buf.done}
			return <-buf.done
		})
	}()

	var failed error
	for h := range queue {
		if failed == nil {
			failed = w.hand(h.entries)
		}
		h.done <- failed
	}
	return <-scanned
}

// concurrent hands emit the rows under prefix from the workers that scan
// them: each worker decodes its batch and hands it to emit itself, so emit
// runs on several goroutines at once and a batch needs no handoff to stay
// valid until emit returns. SeekParquet joins its workers before
// ScanParallel returns, so nothing is emitted after Walk returns.
func (w *walker) concurrent(ctx context.Context, prefix []byte, workers int) error {
	plan, err := w.inv.sp.Plan(ctx, []seekparquet.Selection{{Span: seekparquet.PrefixSpan(prefix)}}, w.inv.rows.columns, nil)
	if err != nil {
		return err
	}

	type buffer struct {
		d       decoder
		entries []listing.Entry
	}
	buffers := sync.Pool{New: func() any {
		return &buffer{d: decoder{rows: w.inv.rows, slab: &slab{}}}
	}}
	return plan.ScanParallel(ctx, workers, nil, func(b *seekparquet.Batch) error {
		buf := buffers.Get().(*buffer)
		defer buffers.Put(buf)
		var err error
		if buf.entries, err = buf.d.batchEntries(b, buf.entries); err != nil {
			return err
		}
		return w.hand(buf.entries)
	})
}
