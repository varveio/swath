// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"context"
	"errors"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// errRoot is the Reason of a subtree target at the root, which is no
// entry: an inventory has no row for it.
var errRoot = errors.New("view: the root has no entry")

// Summarize counts the entries of opts.Kinds at or under each target, as
// package listing states. A target's State and Self are what Lookup
// answers for its key; the root's, a subtree target with an empty key, is
// unknown. A target outside the inventory's scope is unknown with
// ErrOutOfScope as its Reason, and counts nothing. To size a page's child
// folders, summarize its KindDir and KindPrefix entries as subtree
// targets. Every subtree's totals and groups are counted in one fold of
// the rows under them.
func (inv *Inventory) Summarize(ctx context.Context, targets []listing.Target, opts listing.SummaryOptions) ([]listing.TargetSummary, listing.Evidence, error) {
	sel, err := inv.checkSummary(targets, opts)
	if err != nil {
		return nil, listing.Evidence{}, err
	}

	s := newSummary(inv, sel, opts, targets)
	s.outside()
	if err := s.locate(ctx); err != nil {
		return nil, listing.Evidence{}, failed(ctx, err)
	}
	if err := s.readOwn(ctx); err != nil {
		return nil, listing.Evidence{}, failed(ctx, err)
	}
	if err := s.count(ctx); err != nil {
		return nil, listing.Evidence{}, failed(ctx, err)
	}
	s.complete()

	var reads []keyRange
	for i, t := range targets {
		start := len(reads)
		if len(t.Key) > 0 {
			reads = append(reads, inv.nameRanges(t.Key)...)
		}
		if t.Subtree {
			reads = append(reads, prefixRange(t.Key))
		}
		s.out[i].Evidence = inv.evidenceOver(t.Key, reads[start:]...)
	}
	return s.out, inv.evidenceOver(commonPrefix(targets), reads...), nil
}

// commonPrefix is the longest prefix of every target's key: the keys the
// summary is about, so that its evidence can narrow to them.
func commonPrefix(targets []listing.Target) []byte {
	if len(targets) == 0 {
		return nil
	}
	p := targets[0].Key
	for _, t := range targets[1:] {
		n := 0
		for n < len(p) && n < len(t.Key) && p[n] == t.Key[n] {
			n++
		}
		p = p[:n]
	}
	return p
}

// checkSummary refuses targets of the wrong form, a split's bounds out of
// order and a negative number of workers, and returns the kinds the
// options count.
func (inv *Inventory) checkSummary(targets []listing.Target, opts listing.SummaryOptions) (selection, error) {
	for _, t := range targets {
		check := inv.checkKey
		if t.Subtree {
			check = inv.checkPrefix
		}
		if err := check(t.Key); err != nil {
			return selection{}, err
		}
	}
	if err := checkBounds(opts.Split.SizeBounds); err != nil {
		return selection{}, err
	}
	if opts.Workers < 0 {
		return selection{}, invalid("a negative number of workers")
	}
	return selectionOf(opts.Kinds)
}

// checkBounds refuses size bounds that are not positive and strictly
// ascending.
func checkBounds(bounds []int64) error {
	for i, b := range bounds {
		switch {
		case b <= 0:
			return invalid("size bound %d is not positive", b)
		case i > 0 && b <= bounds[i-1]:
			return invalid("size bound %d does not exceed the bound before it", b)
		}
	}
	return nil
}

// summary is one Summarize call: its targets, where their rows lie, and
// their summaries.
type summary struct {
	inv     *Inventory
	sel     selection
	opts    listing.SummaryOptions
	split   listing.Split // opts.Split
	targets []listing.Target
	out     []listing.TargetSummary

	// own holds the row spans of the names of each target's key that hold
	// a row, and under each counted subtree's rows.
	own   [][]seekparquet.RowSpan
	under []seekparquet.RowSpan

	// known marks the targets whose State is set, and done those whose
	// totals are.
	known []bool
	done  []bool
}

func newSummary(inv *Inventory, sel selection, opts listing.SummaryOptions, targets []listing.Target) *summary {
	n := len(targets)
	return &summary{
		inv:     inv,
		sel:     sel,
		opts:    opts,
		split:   opts.Split,
		targets: targets,
		out:     make([]listing.TargetSummary, n),
		own:     make([][]seekparquet.RowSpan, n),
		under:   make([]seekparquet.RowSpan, n),
		known:   make([]bool, n),
		done:    make([]bool, n),
	}
}

// outside answers what needs no read: the targets outside the scope, and
// the root's state.
func (s *summary) outside() {
	for i, t := range s.targets {
		switch {
		case !s.inv.inScope(t.Key):
			s.out[i].Reason, s.out[i].Totals = errOutOfScope, *s.inv.zeroTotals()
			s.known[i], s.done[i] = true, true
		case len(t.Key) == 0:
			s.out[i].Reason, s.known[i] = errRoot, true
		}
	}
}

// counted reports whether target i counts a subtree's rows.
func (s *summary) counted(i int) bool {
	return s.targets[i].Subtree && s.sel.countsAny(s.inv.rows)
}

// locate finds the rows of every target still open, by their keys, in
// one plan that reads no value: the names of its key, and a counted
// subtree's rows.
func (s *summary) locate(ctx context.Context) error {
	type slot struct {
		target int
		under  bool
	}
	var selections []seekparquet.Selection
	var slots []slot
	for i, t := range s.targets {
		if s.done[i] {
			continue
		}
		if !s.known[i] {
			for _, name := range s.inv.keys(t.Key) {
				selections = append(selections, seekparquet.Selection{Span: seekparquet.KeySpan(name)})
				slots = append(slots, slot{target: i})
			}
		}
		if s.counted(i) {
			selections = append(selections, seekparquet.Selection{Span: seekparquet.PrefixSpan(t.Key)})
			slots = append(slots, slot{target: i, under: true})
		}
	}
	if len(selections) == 0 {
		return nil
	}

	plan, err := s.inv.sp.Plan(ctx, selections, nil, nil)
	if err != nil {
		return err
	}
	for j, span := range plan.InputRowSpans() {
		at := slots[j]
		switch {
		case !established(span):
			return errUnknownSpan
		case at.under:
			s.under[at.target] = span
		case !empty(span):
			s.own[at.target] = append(s.own[at.target], span)
		}
	}
	return nil
}

// empty reports whether an established span holds no row.
func empty(span seekparquet.RowSpan) bool {
	lo, _ := span.Start.Ordinal()
	hi, _ := span.End.Ordinal()
	return lo == hi
}

// readOwn reads the entries at the targets' keys, and sets the states of
// those it reads and an exact target's totals and groups.
func (s *summary) readOwn(ctx context.Context) error {
	var admitted []int
	var spans []seekparquet.RowSpan
	for i := range s.targets {
		if s.known[i] {
			continue
		}
		admitted, spans = append(admitted, i), append(spans, s.own[i]...)
	}

	found, err := s.read(ctx, spans)
	if err != nil {
		return err
	}
	for _, i := range admitted {
		t := s.targets[i]
		s.out[i].State, s.out[i].Self, s.out[i].Reason = s.inv.resolve(t.Key, found, s.inv.proves(t.Key, t.Subtree))
		if s.out[i].State == listing.LookupUnknown && s.out[i].Reason == nil {
			s.out[i].Reason = s.inv.gapReason(t.Key)
		}
		s.known[i] = true
		if !t.Subtree {
			s.set(i, s.entryTallies(s.out[i].Self))
		}
	}
	return nil
}

// read reads the entries in spans.
func (s *summary) read(ctx context.Context, spans []seekparquet.RowSpan) (map[string]*listing.Entry, error) {
	if len(spans) == 0 {
		return map[string]*listing.Entry{}, nil
	}
	plan, err := s.inv.sp.PlanRows(ctx, spans, s.inv.rows.columns, nil)
	if err != nil {
		return nil, err
	}
	return s.inv.read(ctx, plan)
}

// count sets the totals and groups of the subtrees still open, counted
// in one fold.
func (s *summary) count(ctx context.Context) error {
	var subtrees []int
	var spans []seekparquet.RowSpan
	for i := range s.targets {
		switch {
		case s.done[i]:
		case !s.counted(i):
			s.out[i].Totals, s.done[i] = *s.inv.zeroTotals(), true
		default:
			subtrees, spans = append(subtrees, i), append(spans, s.under[i])
		}
	}
	if len(spans) == 0 {
		return nil
	}

	folded, err := s.inv.fold(ctx, spans, s.sel, s.opts)
	if err != nil {
		return err
	}
	for j, i := range subtrees {
		s.set(i, folded[j])
	}
	return nil
}

// entryTallies are the groups of one entry when it is counted, and none
// otherwise.
func (s *summary) entryTallies(e *listing.Entry) tallies {
	var ts tallies
	if e != nil && s.sel.counts(e.Kind) {
		it := itemOf(e, s.split)
		if s.opts.OmitNewest {
			it.modified = optional{}
		}
		if s.opts.CountFolderMarkers {
			it.marker = e.Kind == listing.KindObject && folderMarker(e.Key, it.size)
		}
		ts.add(it, s.split.SizeBounds)
	}
	return ts
}

// folderMarker reports whether an object of key and size is a folder
// marker: its size is 0, not unknown, and its key ends in "/".
func folderMarker(key []byte, size optional) bool {
	return size.ok && size.v == 0 && len(key) > 0 && key[len(key)-1] == '/'
}

// set sets target i's totals and groups from its tallies.
func (s *summary) set(i int, ts tallies) {
	t, g := summarized(ts, s.split)
	if s.inv.rows.model == reader.EntryTree {
		t.AllocatedBytes, t.KnownAllocatedBytes = nil, nil
		for j := range g {
			g[j].AllocatedBytes, g[j].KnownAllocatedBytes = nil, nil
		}
	}
	s.out[i].Totals, s.out[i].Groups = t, g
	s.done[i] = true
}

// complete marks the targets whose totals cover everything at or under
// them: the inventory proves absence in the target's question, its
// subtree or its key's names (Inventory.proves), the target is in its
// scope, and its state is known, the root's excepted.
func (s *summary) complete() {
	for i, t := range s.targets {
		known := s.out[i].State != listing.LookupUnknown || len(t.Key) == 0
		s.out[i].Complete = s.inv.proves(t.Key, t.Subtree) && s.inv.inScope(t.Key) && known
	}
}
