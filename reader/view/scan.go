// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"context"
	"math"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader/listing"
)

// Scan returns the next entries at or under req.Prefix in the dataset's
// key order, after req.After, as package listing states. It seeks to its
// start, the first key after req.After (after every key that begins with
// it, with req.AfterSubtree), and reads from there req.Limit rows and one
// more, never a row before its start, so a page late in a large prefix
// costs what the first one does. A page that finds no entry in a
// hierarchical directory also looks the directory up, to tell an empty
// explicit directory from one that is gone. The page and its entries
// belong to the caller.
//
// A prefix outside the inventory's scope is ErrOutOfScope. A hierarchical
// directory the inventory has as another kind, or below a symbolic link,
// is ErrNotDirectory; one with no row and nothing under it is ErrNotFound
// when it proves the absence, and an empty page otherwise, as a Page
// answers. A continuation that finds nothing left answers so too when the
// directory is no longer there.
func (inv *Inventory) Scan(ctx context.Context, req listing.ScanRequest) (listing.ScanPage, error) {
	if err := inv.checkScan(req); err != nil {
		return listing.ScanPage{}, err
	}
	if !inv.inScope(req.Prefix) {
		return listing.ScanPage{}, errOutOfScope
	}

	span := seekparquet.PrefixSpan(req.Prefix)
	switch {
	case req.AfterSubtree:
		span.Start = prefixRange(req.After).end
		if span.Start == nil {
			// After is all 0xff bytes: no key sorts after every key that
			// begins with it, and a non-nil empty End selects nothing.
			span.End = []byte{}
		}
	case len(req.After) > 0:
		span.Start, span.StartExclusive = req.After, true
	}
	// One row beyond the page, which when read shows that another follows.
	rows, err := inv.sp.Rows(ctx, seekparquet.Query{
		Selection: seekparquet.Selection{Span: span},
		Limit:     int64(req.Limit) + 1,
		Columns:   inv.rows.columns,
	}, nil)
	if err != nil {
		return listing.ScanPage{}, failed(ctx, err)
	}

	page := listing.ScanPage{Evidence: inv.evidenceOver(req.Prefix, prefixRange(req.Prefix))}
	if len(rows) > req.Limit {
		rows = rows[:req.Limit]
		page.Next = bytes.Clone(rows[req.Limit-1].Key)
	}
	d := decoder{rows: inv.rows}
	page.Entries = make([]listing.Entry, len(rows))
	for i := range rows {
		if page.Entries[i], err = d.entry(ownedRow(&rows[i])); err != nil {
			return listing.ScanPage{}, failed(ctx, err)
		}
	}

	if len(rows) == 0 && inv.directoryPrefix(req.Prefix) {
		if err := inv.emptyLevel(ctx, req.Prefix, inv.rows, len(req.After) == 0); err != nil {
			return listing.ScanPage{}, failed(ctx, err)
		}
	}
	if page.Next == nil {
		page.Unread = inv.unreadAt(req.Prefix)
	}
	// A span that selects nothing reads nothing, and so meets no canceled
	// context on the way.
	if err := ctx.Err(); err != nil {
		return listing.ScanPage{}, err
	}
	return page, nil
}

// checkScan refuses a request this package does not serve.
func (inv *Inventory) checkScan(req listing.ScanRequest) error {
	if err := inv.checkPrefix(req.Prefix); err != nil {
		return err
	}
	switch {
	case req.Limit < 1 || req.Limit >= math.MaxInt:
		return invalid("a scan's Limit is positive")
	case bytes.IndexByte(req.After, 0) >= 0:
		return invalid("After holds a NUL byte")
	case len(req.After) > 0 && !bytes.HasPrefix(req.After, req.Prefix):
		return invalid("After does not begin with the prefix")
	case req.AfterSubtree && len(req.After) == 0:
		return invalid("AfterSubtree with no After")
	}
	return nil
}
