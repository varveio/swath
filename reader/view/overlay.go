// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"runtime"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/seekparquet/go/experimental/overlay"
	"github.com/varveio/swath/reader/listing"
)

// Overlay is an experimental immutable local inventory view. Every read
// routes through its visible ranges before reading rows. The resolver owns
// each inventory until the overlay calls its release function after the scan.
// It must resolve a source ID to the same immutable dataset on every call.
// This prototype scans visible values for summaries; it is not a summary index.
type Overlay struct {
	aliasMeasurements bool
	version           overlay.View
	base              *Inventory
	resolve           func(context.Context, string) (*Inventory, func(), error)
}

// OpenOverlay constructs an experimental range view without opening its
// sources. Range evidence is a JSON-encoded listing.Evidence, including for
// ranges whose Source is empty. It does not alter an existing manifest.
func OpenOverlay(version overlay.View, base *Inventory, resolve func(context.Context, string) (*Inventory, func(), error)) (*Overlay, error) {
	if base == nil || !base.rows.local || resolve == nil || version.Root == "" {
		return nil, invalid("an overlay needs a local base, a version and a resolver")
	}
	return &Overlay{version: version, base: base, resolve: resolve}, nil
}

// Close releases no resources; the resolver owns its inventories.
func (o *Overlay) Close() error { return nil }

// Evidence returns the earliest acquisition start and earliest finish among
// visible bindings intersecting span, including bindings proving an empty
// range. The finish is a conservative freshness time for the combined answer.
func (o *Overlay) Evidence(ctx context.Context, span seekparquet.Span) (listing.Evidence, error) {
	e := listing.Evidence{Scope: bytes.Clone(span.Prefix), Unlocated: new(int64)}
	next, end := span.Start, span.End
	if span.StartExclusive && next != nil {
		next = append(bytes.Clone(next), 0)
	}
	if bytes.Compare(span.Prefix, next) > 0 {
		next = span.Prefix
	}
	if upper := prefixEnd(span.Prefix); upper != nil && (end == nil || bytes.Compare(upper, end) < 0) {
		end = upper
	}

	seen, gap := false, false
	err := o.version.Visit(ctx, seekparquet.Selection{Span: span}, func(b overlay.Binding, clipped seekparquet.Selection) error {
		if !bytes.Equal(clipped.Start, next) {
			gap = true
		}
		next = clipped.End
		var part listing.Evidence
		if err := json.Unmarshal(b.Evidence, &part); err != nil {
			return fmt.Errorf("overlay evidence: %w", err)
		}
		if part.Started == nil || part.Finished == nil || part.Finished.Before(*part.Started) {
			return invalid("an overlay range lacks an acquisition window")
		}
		if !seen || part.Started.Before(*e.Started) {
			e.Started = clone(part.Started)
		}
		if !seen || part.Finished.Before(*e.Finished) {
			e.Finished = clone(part.Finished)
		}
		if part.Unlocated == nil || *part.Unlocated != 0 {
			e.Unlocated = nil
		}
		seen = true
		return nil
	})
	// Visit skips unbound gaps. They have neither an acquisition date nor
	// a complete listing, even when every emitted binding is complete.
	if !seen || gap || (end == nil) != (next == nil) || !bytes.Equal(end, next) {
		e.Started, e.Finished, e.Unlocated = nil, nil, nil
	}
	return e, failed(ctx, err)
}

// visitEntry serves point lookups and next-entry seeks. A positive limit
// avoids constructing an entire batch of entries to return its first row.
func (o *Overlay) visitEntry(ctx context.Context, selection seekparquet.Selection, emit func(listing.Entry) error) error {
	return o.version.Visit(ctx, selection, func(binding overlay.Binding, clipped seekparquet.Selection) error {
		if binding.Source == "" {
			return nil
		}
		inv, release, err := o.resolve(ctx, binding.Source)
		if err != nil {
			return err
		}
		if release != nil {
			defer release()
		}
		if inv == nil || !inv.rows.local {
			return invalid("an overlay source is not a local inventory")
		}
		d := decoder{rows: inv.rows, slab: &slab{}}
		var entries []listing.Entry
		return inv.sp.Scan(ctx, seekparquet.Query{Selection: clipped, Limit: 1, Columns: inv.rows.columns}, nil, func(batch *seekparquet.Batch) error {
			entries, err = d.batchEntries(batch, entries)
			if err != nil {
				return err
			}
			for _, entry := range entries {
				if err := emit(entry); err != nil {
					return err
				}
			}
			return nil
		})
	})
}

// Lookup resolves an exact name and its ancestors from the same version.
func (o *Overlay) Lookup(ctx context.Context, key []byte) (listing.LookupResult, error) {
	if err := o.base.checkKey(key); err != nil {
		return listing.LookupResult{}, err
	}
	if !o.base.inScope(key) {
		return listing.LookupResult{Reason: errOutOfScope}, nil
	}
	found := make(map[string]*listing.Entry)
	for _, name := range o.base.keys(key) {
		if err := o.visitEntry(ctx, seekparquet.Selection{Span: seekparquet.KeySpan(name)}, func(entry listing.Entry) error {
			found[string(entry.Key)] = cloneEntry(&entry)
			return nil
		}); err != nil {
			return listing.LookupResult{}, failed(ctx, err)
		}
	}
	evidenceKey := key
	for _, name := range o.base.names(key) {
		if found[string(name)] != nil {
			evidenceKey = name
			break
		}
	}
	e, err := o.Evidence(ctx, seekparquet.KeySpan(evidenceKey))
	if err != nil {
		return listing.LookupResult{}, err
	}
	if found[string(evidenceKey)] == nil {
		for _, name := range o.base.names(key) {
			alias, err := o.Evidence(ctx, seekparquet.KeySpan(name))
			if err != nil {
				return listing.LookupResult{}, err
			}
			if alias.Unlocated == nil || *alias.Unlocated != 0 {
				e.Unlocated = nil
			}
			if alias.Started != nil && (e.Started == nil || alias.Started.Before(*e.Started)) {
				e.Started = clone(alias.Started)
			}
			if alias.Finished != nil && (e.Finished == nil || alias.Finished.Before(*e.Finished)) {
				e.Finished = clone(alias.Finished)
			}
		}
	}
	resolver := *o.base
	resolver.provable = e.Unlocated != nil && *e.Unlocated == 0
	state, entry, reason := resolver.resolve(key, found)
	return listing.LookupResult{State: state, Entry: entry, Reason: reason, Evidence: e}, nil
}

// Walk emits only visible rows through each source's existing batched walker.
// Workers has the same meaning as Inventory.Walk; one preserves key order.
func (o *Overlay) Walk(ctx context.Context, request listing.WalkRequest, emit func(listing.WalkBatch) error) (listing.WalkSummary, error) {
	if err := o.base.checkWalk(request, emit); err != nil {
		return listing.WalkSummary{}, err
	}
	if !o.base.inScope(request.Prefix) {
		return listing.WalkSummary{}, errOutOfScope
	}
	e, err := o.Evidence(ctx, seekparquet.PrefixSpan(request.Prefix))
	if err != nil {
		return listing.WalkSummary{}, err
	}
	result := listing.WalkSummary{Evidence: e}
	workers := request.Workers
	if workers == 0 {
		workers = runtime.GOMAXPROCS(0)
	}
	err = o.version.Visit(ctx, seekparquet.Selection{Span: seekparquet.PrefixSpan(request.Prefix)}, func(binding overlay.Binding, clipped seekparquet.Selection) error {
		if binding.Source == "" {
			return nil
		}
		inv, release, err := o.resolve(ctx, binding.Source)
		if err != nil {
			return err
		}
		if release != nil {
			defer release()
		}
		if inv == nil || !inv.rows.local {
			return invalid("an overlay source is not a local inventory")
		}
		walk := walker{inv: inv, emit: emit}
		if workers > 1 {
			err = walk.parallel(ctx, clipped, workers)
		} else {
			err = walk.scan(ctx, clipped)
		}
		result.Entries += walk.entries
		if walk.emitErr != nil {
			return walk.emitErr
		}
		return failed(ctx, err)
	})
	if err != nil {
		return result, err
	}
	result.Complete = e.Unlocated != nil && *e.Unlocated == 0
	if result.Entries == 0 && len(request.Prefix) > 0 {
		if err := o.missingDirectory(ctx, request.Prefix); err != nil {
			result.Complete = false
			return result, err
		}
	}
	return result, nil
}

var errOverlayFirst = errors.New("overlay: first visible row found")

func (o *Overlay) first(ctx context.Context, selection seekparquet.Selection) (*listing.Entry, error) {
	var first *listing.Entry
	err := o.visitEntry(ctx, selection, func(entry listing.Entry) error {
		first = cloneEntry(&entry)
		return errOverlayFirst
	})
	if errors.Is(err, errOverlayFirst) {
		err = nil
	}
	return first, failed(ctx, err)
}

func prefixEnd(prefix []byte) []byte {
	end := bytes.Clone(prefix)
	for i := len(end) - 1; i >= 0; i-- {
		if end[i] != 255 {
			end[i]++
			return end[:i+1]
		}
	}
	return nil
}

// Page seeks to each visible immediate child, skipping its descendants.
// Tokens bind to the immutable range root, so another version refuses them.
func (o *Overlay) Page(ctx context.Context, request listing.PageRequest) (listing.Page, error) {
	return o.page(ctx, request, true)
}

// PageEntries reads the same immediate children and next token as Page.
// It leaves Evidence empty. Callers needing the coverage or acquisition
// window of the whole prefix must use Page.
func (o *Overlay) PageEntries(ctx context.Context, request listing.PageRequest) (listing.Page, error) {
	return o.page(ctx, request, false)
}

func (o *Overlay) page(ctx context.Context, request listing.PageRequest, includeEvidence bool) (listing.Page, error) {
	if err := o.base.checkPage(request); err != nil {
		return listing.Page{}, err
	}
	if !o.base.inScope(request.Prefix) {
		return listing.Page{}, errOutOfScope
	}
	binder := *o.base
	binder.digest = sha256.Sum256([]byte(o.version.Root))
	bind := binder.binding(request.Prefix)
	cursor, err := decodeToken(request.Prefix, bind, request.Token)
	if err != nil {
		return listing.Page{}, err
	}
	page := listing.Page{Entries: []listing.Entry{}}
	if includeEvidence {
		page.Evidence, err = o.Evidence(ctx, seekparquet.PrefixSpan(request.Prefix))
		if err != nil {
			return listing.Page{}, err
		}
	}
	selection := seekparquet.Selection{Span: seekparquet.PrefixSpan(request.Prefix)}
	if cursor != nil {
		if cursor.Prefix != nil {
			selection.Start = prefixEnd(cursor.Prefix)
		} else {
			selection.Cursor = cursor
		}
	}
	var last *seekparquet.Cursor
	for {
		entry, err := o.first(ctx, selection)
		if err != nil {
			return listing.Page{}, err
		}
		if entry == nil {
			break
		}
		if bytes.Equal(entry.Key, request.Prefix) {
			if request.Token == "" {
				page.Self = entry
			}
			selection.Cursor = seekparquet.RowCursor(entry.Key, 0)
			continue
		}
		if len(page.Entries) == request.Limit {
			page.Next, err = encodeToken(bind, last)
			return page, err
		}
		rest := entry.Key[len(request.Prefix):]
		if slash := bytes.IndexByte(rest, '/'); slash >= 0 {
			child := bytes.Clone(entry.Key[:len(request.Prefix)+slash+1])
			if !bytes.Equal(child, entry.Key) {
				self, err := o.Lookup(ctx, child)
				if err != nil {
					return listing.Page{}, err
				}
				entry = self.Entry
				if entry == nil {
					entry = &listing.Entry{Key: child, Kind: listing.KindDir}
				}
			}
			last = seekparquet.PrefixCursor(child)
			selection.Start, selection.Cursor = prefixEnd(child), nil
		} else {
			last = seekparquet.RowCursor(entry.Key, 0)
			selection.Cursor = last
		}
		page.Entries = append(page.Entries, *entry)
	}
	if request.Token == "" && len(request.Prefix) > 0 && page.Self == nil && len(page.Entries) == 0 {
		if err := o.missingDirectory(ctx, request.Prefix); err != nil {
			return listing.Page{}, err
		}
	}
	return page, nil
}

// Summarize folds visible rows and preserves the existing per-entry count
// and grouping rules. Each visible span uses the source inventory's existing
// projected-column fold. File-identity deduplication belongs to package du.
func (o *Overlay) Summarize(ctx context.Context, targets []listing.Target, options listing.SummaryOptions) ([]listing.TargetSummary, listing.Evidence, error) {
	sel, err := o.base.checkSummary(targets, options)
	if err != nil {
		return nil, listing.Evidence{}, err
	}
	out := make([]listing.TargetSummary, len(targets))
	for i, target := range targets {
		if !o.base.inScope(target.Key) {
			out[i].Reason = errOutOfScope
			out[i].Totals = *zeroTotals()
			continue
		}
		if len(target.Key) > 0 {
			lookup, err := o.Lookup(ctx, target.Key)
			if err != nil {
				return nil, listing.Evidence{}, err
			}
			out[i].State, out[i].Self, out[i].Reason = lookup.State, lookup.Entry, lookup.Reason
		} else {
			out[i].Reason = errRoot
		}
		span := seekparquet.KeySpan(target.Key)
		var sums tallies
		if target.Subtree {
			span = seekparquet.PrefixSpan(target.Key)
			err := o.version.Visit(ctx, seekparquet.Selection{Span: span}, func(binding overlay.Binding, clipped seekparquet.Selection) error {
				if binding.Source == "" {
					return nil
				}
				inv, release, err := o.resolve(ctx, binding.Source)
				if err != nil {
					return err
				}
				if release != nil {
					defer release()
				}
				if inv == nil || !inv.rows.local {
					return invalid("an overlay source is not a local inventory")
				}

				plan, err := inv.sp.Plan(ctx, []seekparquet.Selection{clipped}, nil, nil)
				if err != nil {
					return err
				}
				folded, err := inv.fold(ctx, plan.InputRowSpans(), sel, options.Split)
				if err != nil {
					return err
				}
				merge(&sums, &folded[0])
				return nil
			})
			if err != nil {
				return nil, listing.Evidence{}, failed(ctx, err)
			}
		} else if entry := out[i].Self; entry != nil && sel.counts(entry.Kind) {
			sums.add(itemOf(entry, options.Split), options.Split.SizeBounds)
		}
		out[i].Totals, out[i].Groups = summarized(sums, options.Split)
		e, err := o.Evidence(ctx, span)
		if err != nil {
			return nil, listing.Evidence{}, err
		}
		out[i].Complete = e.Unlocated != nil && *e.Unlocated == 0 && (len(target.Key) == 0 || out[i].State != listing.LookupUnknown)
	}
	e, err := o.Evidence(ctx, seekparquet.Span{})
	return out, e, err
}

// missingDirectory preserves the ordinary view's distinction between absent,
// unresolved and non-directory ancestors while looking up the visible version.
func (o *Overlay) missingDirectory(ctx context.Context, prefix []byte) error {
	names := o.base.ancestors(prefix)
	found := make(map[string]*listing.Entry)
	for _, name := range names {
		if err := o.visitEntry(ctx, seekparquet.Selection{Span: seekparquet.KeySpan(name)}, func(entry listing.Entry) error {
			found[string(entry.Key)] = cloneEntry(&entry)
			return nil
		}); err != nil {
			return failed(ctx, err)
		}
	}
	if foundKind(found, names, listing.KindUnknown) {
		return nil
	}
	if foundKind(found, names[:len(names)-1], listing.KindSymlink) {
		return errThroughLink
	}
	if found[string(prefix[:len(prefix)-1])] != nil {
		return errNotDirectory
	}
	e, err := o.Evidence(ctx, seekparquet.PrefixSpan(prefix))
	if err != nil {
		return err
	}
	if e.Unlocated != nil && *e.Unlocated == 0 {
		return errNotFound
	}
	return nil
}
