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

// Page returns the next children of req.Prefix, one level by "/", in byte
// order, as package listing states. A hierarchical child directory is a
// KindDir, from its own row when present or from its descendants' keys when
// implicit. The entry at exactly the prefix comes back as Self on the
// level's first page.
//
// A prefix outside the inventory's scope is ErrOutOfScope. A hierarchical
// directory the inventory has as another kind, or below a symbolic link,
// is ErrNotDirectory; one with no row and nothing under it is ErrNotFound
// when it proves the absence, and an empty page otherwise. A continuation
// that finds nothing left answers so too when the directory is no longer
// there, as at a later snapshot of the dataset than its token's.
func (inv *Inventory) Page(ctx context.Context, req listing.PageRequest) (listing.Page, error) {
	if err := inv.checkPage(req); err != nil {
		return listing.Page{}, err
	}
	if !inv.inScope(req.Prefix) {
		return listing.Page{}, errOutOfScope
	}
	bind := inv.binding(req.Prefix)
	cursor, err := decodeToken(req.Prefix, bind, req.Token)
	if err != nil {
		return listing.Page{}, err
	}
	if len(req.After) > 0 {
		cursor = cursorAfter(req.After)
	}
	rows := inv.rows
	if req.OmitValues {
		rows = rows.names()
	}

	first := cursor == nil
	limit := req.Limit
	if first && len(req.Prefix) > 0 {
		// One more, which is Self when the prefix has an entry.
		limit++
	}
	// And one beyond the page, which when listed shows that another follows.
	entries, err := inv.sp.List(ctx, seekparquet.ListQuery{
		Prefix:    req.Prefix,
		Delimiter: '/',
		Cursor:    cursor,
		Limit:     limit + 1,
		Columns:   rows.columns,
	}, nil)
	if err != nil {
		return listing.Page{}, failed(ctx, err)
	}
	var next *seekparquet.Cursor
	if len(entries) > limit {
		entries = entries[:limit]
		next = entries[limit-1].Cursor()
	}

	page := listing.Page{Evidence: inv.evidenceOver(req.Prefix, prefixRange(req.Prefix))}
	if limit > req.Limit {
		if page.Self, entries, next, err = rows.self(req.Prefix, req.Limit, entries, next); err != nil {
			return listing.Page{}, failed(ctx, err)
		}
	}
	page.Entries = make([]listing.Entry, len(entries))
	if err := inv.countSubtrees(ctx, entries, page.Entries); err != nil {
		return listing.Page{}, failed(ctx, err)
	}
	for i := range entries {
		e, err := rows.listedEntry(entries[i])
		if err != nil {
			return listing.Page{}, failed(ctx, err)
		}
		e.SubtreeEntries = page.Entries[i].SubtreeEntries
		page.Entries[i] = *e
	}

	if len(page.Entries) == 0 && page.Self == nil && inv.directoryPrefix(req.Prefix) {
		if err := inv.emptyLevel(ctx, req.Prefix, rows, first); err != nil {
			return listing.Page{}, failed(ctx, err)
		}
	}
	if next != nil {
		if page.Next, err = encodeToken(bind, next); err != nil {
			return listing.Page{}, failed(ctx, err)
		}
	}
	return page, nil
}

// self takes the entry at exactly prefix from the first page of its
// level, listed with one entry more than limit for it: Self when the
// first entry is it, else the page cut to limit, continuing after its
// last entry.
func (s rowShape) self(prefix []byte, limit int, entries []seekparquet.ListEntry, next *seekparquet.Cursor) (*listing.Entry, []seekparquet.ListEntry, *seekparquet.Cursor, error) {
	if len(entries) > 0 && entries[0].Row != nil && bytes.Equal(entries[0].Row.Key, prefix) {
		self, err := s.listedEntry(entries[0])
		return self, entries[1:], next, err
	}
	if len(entries) > limit {
		entries = entries[:limit]
		next = entries[limit-1].Cursor()
	}
	return nil, entries, next, nil
}

// checkPage refuses a request this package does not serve.
func (inv *Inventory) checkPage(req listing.PageRequest) error {
	if err := inv.checkPrefix(req.Prefix); err != nil {
		return err
	}
	if req.Limit < 1 || req.Limit >= math.MaxInt-1 {
		return invalid("a page's Limit is positive")
	}
	if req.Token != "" && len(req.After) > 0 {
		return invalid("a page continues from a Token or an After, not both")
	}
	if len(req.After) > 0 {
		return inv.checkAfter(req.Prefix, req.After)
	}
	return nil
}

// listedEntry is one entry of a delimited listing, the caller's to keep.
// An object store's common prefix is a KindPrefix entry, whose Self is the
// object at its key when the listing paired it; a local or tree
// inventory's is its directory, from the directory's own row when the
// listing paired it (ListEntry.Exact), else its key alone.
func (s rowShape) listedEntry(le seekparquet.ListEntry) (*listing.Entry, error) {
	d := decoder{rows: s}
	switch {
	case le.Row != nil:
		e, err := d.entry(ownedRow(le.Row))
		return &e, err
	case !s.hierarchical():
		e, err := prefixEntry(le.CommonPrefix, listing.KindPrefix)
		if err != nil || le.Exact == nil {
			return e, err
		}
		self, err := d.entry(ownedRow(le.Exact))
		e.Self = &self
		return e, err
	case le.Exact != nil:
		e, err := d.entry(ownedRow(le.Exact))
		return &e, err
	}
	return prefixEntry(le.CommonPrefix, listing.KindDir)
}

// countSubtrees sets Entry.SubtreeEntries of a page's entries, each that of
// the listed one at its index. It leaves nil one that is no common
// prefix, and one whose rows the listing did not find both ends of, or that a
// part no read has checked holds rows of. It reads nothing.
func (inv *Inventory) countSubtrees(ctx context.Context, listed []seekparquet.ListEntry, entries []listing.Entry) error {
	var spans []seekparquet.RowSpan
	var at []int // the index of each span's entry
	for i, le := range listed {
		if le.Row == nil && established(le.Rows) {
			spans, at = append(spans, le.Rows), append(at, i)
		}
	}
	if len(spans) == 0 {
		return nil
	}
	// Each question looks at every part. One answers for them all when their
	// parts are checked, as they mostly are; else ask of each half.
	var count func(spans []seekparquet.RowSpan, at []int) error
	count = func(spans []seekparquet.RowSpan, at []int) error {
		checked, err := inv.checked(ctx, spans)
		switch {
		case err != nil:
			return err
		case checked:
			for j, span := range spans {
				start, _ := span.Start.Ordinal()
				end, _ := span.End.Ordinal()
				n := end - start
				entries[at[j]].SubtreeEntries = &n
			}
		case len(spans) > 1:
			half := len(spans) / 2
			if err := count(spans[:half], at[:half]); err != nil {
				return err
			}
			return count(spans[half:], at[half:])
		}
		return nil
	}
	return count(spans, at)
}

// prefixEntry is the entry of a common prefix with no row of its own, a
// key the listing made from its rows' keys: checked as a row's key is.
func prefixEntry(key []byte, kind listing.Kind) (*listing.Entry, error) {
	if bytes.IndexByte(key, 0) >= 0 {
		return nil, errNULKey
	}
	return &listing.Entry{Key: key, Kind: kind}, nil
}

// emptyLevel explains a hierarchical directory level that returned nothing:
// on its first page, a directory with no row and nothing under it
// (missingDirectory); on a continuation, which a token may carry from an
// earlier snapshot of the dataset, the same when the level holds no entry
// at all in this snapshot, its own row included, and nothing when it does.
func (inv *Inventory) emptyLevel(ctx context.Context, prefix []byte, rows rowShape, first bool) error {
	if !first {
		entries, err := inv.sp.List(ctx, seekparquet.ListQuery{Prefix: prefix, Delimiter: '/', Limit: 1}, nil)
		if err != nil || len(entries) > 0 {
			return err
		}
	}
	return inv.missingDirectory(ctx, prefix, rows)
}

// missingDirectory explains a hierarchical directory key with no row and
// nothing under it: nothing when its name or an ancestor is an entry of
// unknown kind, ErrNotDirectory when an ancestor is a symbolic link or the
// inventory has its name as another kind, ErrNotFound when the inventory
// proves it absent, else nothing. The entries it finds are read and checked
// as rows says.
func (inv *Inventory) missingDirectory(ctx context.Context, prefix []byte, rows rowShape) error {
	name := prefix[:len(prefix)-1]
	names := inv.ancestors(prefix) // the names on the way to it, then name
	found, err := inv.entries(ctx, names, rows)
	switch {
	case err != nil:
		return err
	case foundKind(found, names, listing.KindUnknown):
		return nil
	case foundKind(found, names[:len(names)-1], listing.KindSymlink):
		return errThroughLink
	case found[string(name)] != nil:
		return errNotDirectory
	case inv.proves(prefix, true):
		return errNotFound
	}
	return nil
}

var (
	errNotDirectory = wrap(listing.ErrNotDirectory, "the inventory lists the name as another kind")
	errNotFound     = wrap(listing.ErrNotFound, "the inventory has no such directory")
)
