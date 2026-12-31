// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"context"
	"errors"
	"slices"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/reader/listing"
)

// Lookup says what is at exactly key: present when the inventory has a row
// for it; absent only where the package documentation says the inventory
// proves it; otherwise unknown. A key at or under a local entry of unknown
// kind is unknown with a Reason that says so, and one that a place a
// refreshed range's read could not read leaves out with that place's
// class. The place's own key is present when the inventory has its row:
// a directory the read could not open was listed by its parent, and only
// what lies under it is unknown. A read that fails is Lookup's error.
func (inv *Inventory) Lookup(ctx context.Context, key []byte) (listing.LookupResult, error) {
	if err := inv.checkKey(key); err != nil {
		return listing.LookupResult{}, err
	}
	result := listing.LookupResult{Evidence: inv.evidenceOver(key, inv.nameRanges(key)...)}
	if !inv.inScope(key) {
		result.Reason = errOutOfScope
		return result, nil
	}

	found, err := inv.entries(ctx, inv.keys(key), inv.rows)
	if err != nil {
		return listing.LookupResult{}, failed(ctx, err)
	}
	result.State, result.Entry, result.Reason = inv.resolve(key, found, inv.proves(key, false))
	if result.State == listing.LookupUnknown && result.Reason == nil {
		result.Reason = inv.gapReason(key)
	}
	return result, nil
}

// gapReason is the Reason of an unknown answer about key's names that a
// place a refreshed range's read could not read explains: the class of
// the first place that leaves out one of them; nil when none does.
func (inv *Inventory) gapReason(key []byte) error {
	if len(key) == 0 {
		return nil
	}
	if located, _ := inv.gapsIn(inv.nameRanges(key)); len(located) > 0 {
		return reasonClass(located[0].Reason)
	}
	return nil
}

// keys are the keys whose entries answer what is at key: its names and
// its ancestors.
func (inv *Inventory) keys(key []byte) [][]byte {
	return append(inv.names(key), inv.ancestors(key)...)
}

// names are the keys an entry at key may have: key, and on a local or
// tree inventory the directory key "key/" of a key without a trailing "/".
func (inv *Inventory) names(key []byte) [][]byte {
	if !inv.rows.hierarchical() || key[len(key)-1] == '/' {
		return [][]byte{key}
	}
	return [][]byte{key, append(bytes.Clone(key), '/')}
}

// nameRanges are the ranges of key's names, whose rows a lookup of key
// answers from.
func (inv *Inventory) nameRanges(key []byte) []keyRange {
	var out []keyRange
	for _, name := range inv.names(key) {
		out = append(out, exactRange(name))
	}
	return out
}

// ancestors are the names on the way to a local or tree key, each
// component but the last without its trailing "/": "a" and "a/b" for
// "a/b/c" and for "a/b/". An entry of unknown kind at one of them may be
// a directory the listing did not read, so it proves nothing absent at or
// under it. An object store has none.
func (inv *Inventory) ancestors(key []byte) [][]byte {
	if !inv.rows.hierarchical() {
		return nil
	}
	var out [][]byte
	for i, c := range key {
		if c == '/' && i > 0 {
			out = append(out, key[:i])
		}
	}
	return out
}

var (
	// errUnresolvedKind is the Reason of a key the inventory cannot prove
	// absent because an entry on the way to it is of unknown kind.
	errUnresolvedKind = errors.New("view: an entry on the way to the key is of a kind the listing did not resolve")
	// errThroughLink is the Reason of a key below a symbolic link, which
	// no listing follows: not reached, never absent. Its class is the one
	// a live local source gives a path through a link.
	errThroughLink = wrap(listing.ErrNotDirectory, "a symbolic link on the way to the key is not followed")
)

// resolve answers what is at key from the entries found at its keys: the
// entry at key itself before a directory's; else unknown with
// errThroughLink when an ancestor found is a symbolic link; else absent
// when provable (Inventory.proves) and no ancestor found is of unknown
// kind; else unknown, with errUnresolvedKind when such an ancestor is the
// reason.
func (inv *Inventory) resolve(key []byte, found map[string]*listing.Entry, provable bool) (listing.LookupState, *listing.Entry, error) {
	for _, name := range inv.names(key) {
		if e := found[string(name)]; e != nil {
			return listing.LookupPresent, cloneEntry(e), nil
		}
	}
	ancestors := inv.ancestors(key)
	switch {
	case foundKind(found, ancestors, listing.KindSymlink):
		return listing.LookupUnknown, nil, errThroughLink
	case !provable:
		return listing.LookupUnknown, nil, nil
	case foundKind(found, ancestors, listing.KindUnknown):
		return listing.LookupUnknown, nil, errUnresolvedKind
	}
	return listing.LookupAbsent, nil, nil
}

// foundKind reports whether an entry found at one of keys is of kind k.
func foundKind(found map[string]*listing.Entry, keys [][]byte, k listing.Kind) bool {
	for _, key := range keys {
		if e := found[string(key)]; e != nil && e.Kind == k {
			return true
		}
	}
	return false
}

// entries reads the entries at keys, as rows projects them, by their keys, in
// one planned scan.
func (inv *Inventory) entries(ctx context.Context, keys [][]byte, rows rowShape) (map[string]*listing.Entry, error) {
	if len(keys) == 0 {
		return map[string]*listing.Entry{}, nil
	}
	keys = slices.Clone(keys)
	slices.SortFunc(keys, bytes.Compare)
	keys = slices.CompactFunc(keys, bytes.Equal)
	selections := make([]seekparquet.Selection, len(keys))
	for i, key := range keys {
		selections[i] = seekparquet.Selection{Span: seekparquet.KeySpan(key)}
	}

	plan, err := inv.sp.Plan(ctx, selections, rows.columns, nil)
	if err != nil {
		return nil, err
	}
	return inv.read(ctx, plan, rows)
}

// read reads the entries a plan of rows' columns selects, by their keys.
func (inv *Inventory) read(ctx context.Context, plan *seekparquet.Plan, rows rowShape) (map[string]*listing.Entry, error) {
	found := map[string]*listing.Entry{}
	d := decoder{rows: rows}
	var batch []listing.Entry
	err := plan.Scan(ctx, nil, func(b *seekparquet.Batch) error {
		var err error
		if batch, err = d.batchEntries(b, batch); err != nil {
			return err
		}
		for _, e := range batch {
			e.Key = bytes.Clone(e.Key)
			found[string(e.Key)] = &e
		}
		return nil
	})
	if err != nil {
		return nil, err
	}
	return found, nil
}
