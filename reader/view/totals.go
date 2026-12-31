// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"cmp"
	"context"
	"errors"
	"fmt"
	"runtime"
	"slices"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// lastKind is the greatest Kind.
const lastKind = listing.KindUnknown

// selection is the kinds a summary counts: files and objects unless the
// options name others. KindPrefix is never counted.
type selection struct {
	kinds [lastKind + 1]bool
}

func selectionOf(kinds []listing.Kind) (selection, error) {
	var s selection
	if len(kinds) == 0 {
		kinds = []listing.Kind{listing.KindFile, listing.KindObject}
	}
	for _, k := range kinds {
		if k == 0 || k > lastKind {
			return selection{}, invalid("%v is no kind", k)
		}
		s.kinds[k] = true
	}
	return s, nil
}

func (s selection) counts(k listing.Kind) bool {
	return k != listing.KindPrefix && s.kinds[k]
}

// countsAny reports whether the selection counts any row of the shape.
func (s selection) countsAny(rows rowShape) bool {
	if !rows.hierarchical() {
		return s.counts(listing.KindObject)
	}
	for _, k := range rows.kinds {
		if s.counts(k) {
			return true
		}
	}
	return false
}

// errUnknownTotal reports a span whose fold SeekParquet left inexact,
// which with no value budget it reads every value to give.
var errUnknownTotal = wrap(listing.ErrUnsupported, "an aggregation left a total unknown")

// fold counts the rows of the selection's kinds in each span into their
// groups, in one fold of opts.Workers workers that reads every value it
// needs and, unless opts.TrustKeyOrder, checks the order of every key it
// counts.
func (inv *Inventory) fold(ctx context.Context, spans []seekparquet.RowSpan, sel selection, opts listing.SummaryOptions) ([]tallies, error) {
	var f seekparquet.Fold[tallies]
	if inv.rows.hierarchical() {
		f = treeFold(inv.rows, sel, opts)
	} else {
		f = objectFold(inv.rows, opts)
	}
	workers := opts.Workers
	if workers == 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	opt := seekparquet.FoldOptions{Workers: workers, CheckKeys: !opts.TrustKeyOrder}
	if opts.TrustKeyOrder {
		// Without the key check SeekParquet leaves a span unknown while it
		// covers a part no read has checked, whose rows only the manifest
		// counts.
		if err := inv.checkParts(ctx, spans); err != nil {
			return nil, err
		}
	}
	results, err := seekparquet.FoldRows(ctx, inv.sp, spans, f, opt, nil)
	if err != nil {
		return nil, err
	}

	out := make([]tallies, len(results))
	for i, r := range results {
		if r.Status != seekparquet.FoldExact {
			return nil, errUnknownTotal
		}
		out[i] = r.Value
	}
	return out, nil
}

// checkParts has every part that holds a row of spans checked, so that their
// positions count their rows. It reads no page index and no page, which the
// fold plans, and nothing at all once earlier reads have checked the parts.
func (inv *Inventory) checkParts(ctx context.Context, spans []seekparquet.RowSpan) error {
	checked, err := inv.checked(ctx, spans)
	if err != nil || checked {
		return err
	}
	for _, i := range partsUnder(inv.sp.Metadata().Parts, spans) {
		if _, err := inv.sp.Columns(ctx, i, nil); err != nil {
			return err
		}
	}
	return nil
}

// partsUnder returns the indices of the parts that hold a row of spans, each
// once and in order.
func partsUnder(parts []seekparquet.PartEntry, spans []seekparquet.RowSpan) []int {
	ordinal := func(p seekparquet.RowPosition) int64 { n, _ := p.Ordinal(); return n }
	spans = slices.DeleteFunc(slices.Clone(spans), func(s seekparquet.RowSpan) bool { return s.Start == s.End })
	slices.SortFunc(spans, func(a, b seekparquet.RowSpan) int { return cmp.Compare(ordinal(a.Start), ordinal(b.Start)) })

	var under []int
	var first, reach int64 // the part's first row, and the end of the spans begun
	for i, p := range parts {
		next := first + p.Rows
		for len(spans) > 0 && ordinal(spans[0].Start) < next {
			reach = max(reach, ordinal(spans[0].End))
			spans = spans[1:]
		}
		if reach > first {
			under = append(under, i)
		}
		first = next
	}
	return under
}

// checked reports whether an earlier read has checked every part that holds a
// row of spans, so that their positions count them. It reads nothing.
func (inv *Inventory) checked(ctx context.Context, spans []seekparquet.RowSpan) (bool, error) {
	plan, err := inv.sp.PlanRows(ctx, spans, nil, nil)
	if err != nil {
		return false, err
	}
	_, exact := plan.Count()
	return exact, nil
}

// objectFold counts an object inventory's rows, checking every row as the
// view checks an entry. Its rows have no space on disk. It projects size,
// last_modified and storage_class when the schema has them and the
// options use them, and the key when the options count folder markers.
func objectFold(rows rowShape, opts listing.SummaryOptions) seekparquet.Fold[tallies] {
	columns := []string{"size"}
	modifiedSlot, classSlot, keySlot := -1, -1, -1
	if rows.modified >= 0 && !opts.OmitNewest {
		modifiedSlot, columns = len(columns), append(columns, rows.columns[rows.modified])
	}
	if rows.class >= 0 && opts.Split.StorageClass {
		classSlot, columns = len(columns), append(columns, rows.columns[rows.class])
	}
	if opts.CountFolderMarkers {
		keySlot, columns = len(columns), append(columns, "key")
	}
	bounds := opts.Split.SizeBounds
	return seekparquet.Fold[tallies]{Columns: columns,
		Add: func(acc *tallies, b *seekparquet.ValueBatch) error {
			size := b.Column(slotSize)
			if err := sizes(size, "size"); err != nil {
				return err
			}
			var modified, class, key seekparquet.ColumnView
			if modifiedSlot >= 0 {
				modified = b.Column(modifiedSlot)
				if err := present(modified, "last_modified", seekparquet.KindInt64); err != nil {
					return err
				}
			}
			if classSlot >= 0 {
				class = b.Column(classSlot)
				if err := present(class, "storage_class", seekparquet.KindByteArray); err != nil {
					return err
				}
			}
			if keySlot >= 0 {
				key = b.Column(keySlot)
				if err := present(key, "key", seekparquet.KindByteArray); err != nil {
					return err
				}
			}
			var at cursor
			for i := range b.Len() {
				if rows.sizeRequired && size.IsNull(i) {
					return &reader.SemanticError{Kind: reader.KindRow, Column: "size", Err: errors.New("null in a required column")}
				}
				it := item{size: int64Of(size, i)}
				if modifiedSlot >= 0 {
					it.modified = int64Of(modified, i)
					if rows.modifiedRequired && !it.modified.ok {
						return &reader.SemanticError{Kind: reader.KindRow, Column: "last_modified", Err: errors.New("null in a required column")}
					}
				}
				if classSlot >= 0 && !class.IsNull(i) {
					it.class, it.classed = class.Bytes(i), true
				}
				if keySlot >= 0 {
					it.marker = folderMarker(key.Bytes(i), it.size)
				}
				at.add(acc, &it, bounds)
			}
			return nil
		}, Merge: merge}
}

// treeFold counts a local or tree inventory's rows of the selection's
// kinds, checking every row as the view checks an entry. Its rows have no
// storage class. It projects allocated_bytes when the schema has it
// (EntryLocal) and last_modified unless the options omit Newest.
func treeFold(rows rowShape, sel selection, opts listing.SummaryOptions) seekparquet.Fold[tallies] {
	columns := []string{"size"}
	allocatedSlot := -1
	if rows.allocated >= 0 {
		allocatedSlot, columns = len(columns), append(columns, "allocated_bytes")
	}
	kindSlot := len(columns)
	columns = append(columns, "kind")
	modifiedSlot := -1
	if rows.modified >= 0 && !opts.OmitNewest {
		modifiedSlot, columns = len(columns), append(columns, "last_modified")
	}
	return seekparquet.Fold[tallies]{
		Columns: columns,
		Add: func(acc *tallies, b *seekparquet.ValueBatch) error {
			size := b.Column(slotSize)
			kind := b.Column(kindSlot)
			var allocated, modified seekparquet.ColumnView
			if allocatedSlot >= 0 {
				allocated = b.Column(allocatedSlot)
			}
			if modifiedSlot >= 0 {
				modified = b.Column(modifiedSlot)
			}
			if err := checkTree(rows, kind, size, allocated, modified, allocatedSlot >= 0, modifiedSlot >= 0); err != nil {
				return err
			}

			var at cursor
			for i := range b.Len() {
				k := rows.kinds[string(kind.Bytes(i))]
				if !sel.counts(k) {
					continue
				}
				it := item{size: int64Of(size, i)}
				if k == listing.KindHardlink {
					it.size = optional{v: 0, ok: true}
				}
				if allocatedSlot >= 0 {
					it.allocated = int64Of(allocated, i)
				}
				if modifiedSlot >= 0 {
					it.modified = int64Of(modified, i)
				}
				at.add(acc, &it, opts.Split.SizeBounds)
			}
			return nil
		},
		Merge: merge,
	}
}

// checkTree refuses a batch of local or tree rows the view would refuse as
// entries: a column absent or of another type, a kind the schema does not
// write, a negative size or a null required modification time. It checks
// allocated_bytes and last_modified only when the fold reads them.
func checkTree(rows rowShape, kind, size, allocated, modified seekparquet.ColumnView, hasAlloc, dated bool) error {
	if err := present(kind, "kind", seekparquet.KindByteArray); err != nil {
		return err
	}
	if dated {
		if err := present(modified, "last_modified", seekparquet.KindInt64); err != nil {
			return err
		}
	}
	for i := range kind.Len() {
		if _, ok := rows.kinds[string(kind.Bytes(i))]; kind.IsNull(i) || !ok {
			return &reader.SemanticError{Kind: reader.KindRow, Column: "kind", Err: errors.New("null, or not a kind swath writes")}
		}
	}
	if err := sizes(size, "size"); err != nil {
		return err
	}
	if hasAlloc {
		if err := sizes(allocated, "allocated_bytes"); err != nil {
			return err
		}
	}
	if dated && rows.modifiedRequired {
		for i := range modified.Len() {
			if modified.IsNull(i) {
				return &reader.SemanticError{Kind: reader.KindRow, Column: "last_modified", Err: errors.New("null in a required column")}
			}
		}
	}
	return nil
}

// int64Of is row i's value of a checked int64 column, absent for a null.
func int64Of(c seekparquet.ColumnView, i int) optional {
	if c.IsNull(i) {
		return optional{}
	}
	return optional{v: c.Int64(i), ok: true}
}

// zeroTotals are the totals of no counted entry. Tree inventories have no
// space on disk, so their allocated totals remain nil even when zero entries
// are counted.
func (inv *Inventory) zeroTotals() *listing.Totals {
	t := &listing.Totals{Bytes: new(int64), KnownBytes: new(int64)}
	if inv.rows.model != reader.EntryTree {
		t.AllocatedBytes, t.KnownAllocatedBytes = new(int64), new(int64)
	}
	return t
}

// present refuses a column a part lacks or holds with another physical
// type.
func present(c seekparquet.ColumnView, name string, want seekparquet.Kind) error {
	switch {
	case !c.Present():
		return &reader.SemanticError{Kind: reader.KindSchema, Column: name, Err: errors.New("absent from a part")}
	case c.Kind() != want:
		return &reader.SemanticError{Kind: reader.KindSchema, Column: name, Err: fmt.Errorf("a %s column, the schema's type is %s", c.Kind(), want)}
	}
	return nil
}

// sizes refuses a byte count that is negative.
func sizes(c seekparquet.ColumnView, name string) error {
	if err := present(c, name, seekparquet.KindInt64); err != nil {
		return err
	}
	for i := range c.Len() {
		if !c.IsNull(i) && c.Int64(i) < 0 {
			return &reader.SemanticError{Kind: reader.KindRow, Column: name, Err: errors.New("negative")}
		}
	}
	return nil
}

// established reports whether both of span's boundaries are known.
func established(span seekparquet.RowSpan) bool {
	_, start := span.Start.Ordinal()
	_, end := span.End.Ordinal()
	return start && end
}

// errUnknownSpan reports a span SeekParquet did not establish.
var errUnknownSpan = wrap(listing.ErrUnsupported, "a selection's rows are not established")
