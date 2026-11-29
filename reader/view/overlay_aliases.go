// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/seekparquet/go/experimental/overlay"
	"github.com/varveio/swath/reader/du"
	"github.com/varveio/swath/reader/listing"
)

// WithAliasMeasurements returns a view that reconciles shared metadata for
// aggregate reads spanning acquisitions. Ordinary row reads stay unchanged.
func (o *Overlay) WithAliasMeasurements() *Overlay {
	v := *o
	v.aliasMeasurements = true
	return &v
}

type aliasVersion struct {
	source   string
	finished time.Time
	entry    *listing.Entry
}

type aliasScope struct {
	winner        *aliasVersion
	mixed         bool
	multipleLinks bool
}

func (scope *aliasScope) observe(row *aliasVersion) {
	scope.multipleLinks = scope.multipleLinks || *row.entry.Links > 1
	old := scope.winner
	if old != nil {
		scope.mixed = scope.mixed || old.source != row.source
		if row.finished.Before(old.finished) || row.finished.Equal(old.finished) && bytes.Compare(row.entry.Key, old.entry.Key) >= 0 {
			return
		}
	}
	scope.winner = row
}

type aliasObservation struct {
	whole  aliasScope
	names  map[string]*aliasVersion
	below  map[string]*aliasScope
	direct map[string]*aliasScope
}

func includeAlias(scopes map[string]*aliasScope, prefix string, row *aliasVersion, remaining *int) error {
	scope := scopes[prefix]
	if scope == nil {
		if *remaining <= 0 {
			return du.ErrInodeLimit
		}
		*remaining -= 1
		scope = &aliasScope{}
		scopes[prefix] = scope
	}
	scope.observe(row)
	return nil
}

func (file *aliasObservation) indexScopes(remaining *int) error {
	file.below = map[string]*aliasScope{}
	file.direct = map[string]*aliasScope{}
	for key, row := range file.names {
		parent := ""
		if err := includeAlias(file.below, parent, row, remaining); err != nil {
			return err
		}
		for i := 0; i < len(key); i++ {
			if key[i] == '/' {
				parent = key[:i+1]
				if err := includeAlias(file.below, parent, row, remaining); err != nil {
					return err
				}
			}
		}
		if err := includeAlias(file.direct, parent, row, remaining); err != nil {
			return err
		}
	}
	return nil
}

// AliasStats holds shared file metadata for one aggregate's visible scope.
// A nil result means the ordinary tally already has the right figures.
type AliasStats struct {
	files map[FileIdentity]*aliasObservation
}

// ForTally preserves the name and supplies the winning observation's measures.
// The returned link count marks the row for inode deduplication, including
// when the latest or an earlier name observed a link count of one. It is for
// aggregate arithmetic only. The returned fields are read-only. An individual
// name retains its own recorded stat.
func (stats *AliasStats) ForTally(e listing.Entry) listing.Entry {
	file := stats.shared(e)
	if file == nil {
		return e
	}
	return tallyStat(e, file.whole.winner.entry)
}

func (stats *AliasStats) shared(e listing.Entry) *aliasObservation {
	if stats == nil || e.Kind != listing.KindFile || e.Device == nil || e.Inode == nil || e.Links == nil || *e.Links == 0 {
		return nil
	}
	file := stats.files[FileIdentity{*e.Device, *e.Inode}]
	if file == nil || file.names[string(e.Key)] == nil {
		return nil
	}
	return file
}

// MixedName reports whether the requested measurement spans acquisitions of
// this name's linked identity.
func (stats *AliasStats) MixedName(e listing.Entry) bool {
	return stats.shared(e) != nil
}

// ForFolder supplies this name's stat for a directory figure inside the
// original measurement. direct selects its immediate files only. An exact
// file registration receives its own stat. An unshared scope keeps each
// name's raw link count and values.
func (stats *AliasStats) ForFolder(e listing.Entry, prefix string, direct bool) listing.Entry {
	file := stats.shared(e)
	if file == nil {
		return e
	}
	row := file.names[string(e.Key)]
	scope := file.below[prefix]
	if direct {
		scope = file.direct[prefix]
	}
	if scope == nil || !scope.mixed || !scope.multipleLinks {
		return *row.entry
	}
	return tallyStat(*row.entry, scope.winner.entry)
}

func tallyStat(e listing.Entry, newest *listing.Entry) listing.Entry {
	e.Size, e.AllocatedBytes, e.LastModified = newest.Size, newest.AllocatedBytes, newest.LastModified
	e.Links = new(uint32(2))
	return e
}

var errMixedAliasSources = errors.New("alias scope covers multiple acquisitions")

// AliasStats resolves visible regular file names with equal device and inode
// across acquisitions under prefix. At least one reached name must report
// multiple links. The latest binding finish wins, with the smallest name on
// a tie. eligible excludes names outside the caller's measurement boundary;
// nil admits every name in the prefix. limit bounds identities, matched names,
// and directory index entries separately. Keys are also bounded by 64 MiB.
func (o *Overlay) AliasStats(ctx context.Context, prefix []byte, limit int, eligible func([]byte) (bool, error)) (*AliasStats, error) {
	if !o.aliasMeasurements {
		return nil, nil
	}
	if limit < 1 {
		return nil, invalid("alias identity limit must be positive")
	}
	if err := o.base.checkPrefix(prefix); err != nil {
		return nil, err
	}
	if !o.base.inScope(prefix) {
		return nil, errOutOfScope
	}
	selection := seekparquet.Selection{Span: seekparquet.PrefixSpan(prefix)}
	first := ""
	err := o.version.Visit(ctx, selection, func(b overlay.Binding, _ seekparquet.Selection) error {
		if b.Source != "" {
			if first != "" && first != b.Source {
				return errMixedAliasSources
			}
			first = b.Source
		}
		return nil
	})
	if !errors.Is(err, errMixedAliasSources) {
		return nil, err
	}

	wanted := map[FileIdentity]struct{}{}
	err = o.aliasParts(ctx, selection, func(inv *Inventory, _ overlay.Binding, sel seekparquet.Selection) error {
		return linkedRegularIDs(ctx, inv, sel, wanted, limit)
	})
	if err != nil || len(wanted) == 0 {
		return nil, err
	}

	// The second projection reads full stat columns only for shards that
	// contain one of the candidate identities, including single-link rows.
	rows, complete, err := o.AcquiredRows(ctx, []seekparquet.Selection{selection}, wanted, limit, 64<<20)
	if err != nil {
		return nil, err
	}
	if !complete {
		return nil, fmt.Errorf("cannot retain complete shared file evidence: %w", du.ErrInodeLimit)
	}
	files := map[FileIdentity]*aliasObservation{}
	for i := range rows {
		row := &rows[i]
		e := row.Entry
		if e.Kind != listing.KindFile || e.Links == nil || *e.Links == 0 {
			continue
		}
		if eligible != nil {
			ok, err := eligible(e.Key)
			if err != nil {
				return nil, err
			}
			if !ok {
				continue
			}
		}
		id := FileIdentity{Device: *e.Device, Inode: *e.Inode}
		file := files[id]
		if file == nil {
			file = &aliasObservation{names: map[string]*aliasVersion{}}
			files[id] = file
		}
		version := &aliasVersion{source: row.Source, finished: row.Finished, entry: &e}
		file.names[string(e.Key)] = version
		file.whole.observe(version)
	}
	remaining := limit
	for id, file := range files {
		if !file.whole.mixed || !file.whole.multipleLinks {
			delete(files, id)
			continue
		}
		if err := file.indexScopes(&remaining); err != nil {
			return nil, err
		}
	}
	if len(files) == 0 {
		return nil, nil
	}
	return &AliasStats{files: files}, nil
}

// linkedRegularIDs inspects only the identity, kind and link count. A row
// with one link can match an existing witness but cannot create one.
func linkedRegularIDs(ctx context.Context, inv *Inventory, sel seekparquet.Selection, wanted map[FileIdentity]struct{}, limit int) error {
	plan, err := inv.sp.Plan(ctx, []seekparquet.Selection{sel}, nil, nil)
	if err != nil {
		return err
	}
	columns := []string{"kind", "nlink", "dev", "inode"}
	fold := seekparquet.Fold[map[FileIdentity]struct{}]{
		Columns: columns,
		Add: func(ids *map[FileIdentity]struct{}, batch *seekparquet.ValueBatch) error {
			k, n, d, i := batch.Column(0), batch.Column(1), batch.Column(2), batch.Column(3)
			for slot, typ := range []seekparquet.Kind{seekparquet.KindByteArray, seekparquet.KindInt32, seekparquet.KindInt64, seekparquet.KindInt64} {
				if err := present(batch.Column(slot), columns[slot], typ); err != nil {
					return err
				}
			}
			for row := range batch.Len() {
				if n.IsNull(row) || n.Uint32(row) <= 1 || d.IsNull(row) || i.IsNull(row) || k.IsNull(row) || !bytes.Equal(k.Bytes(row), []byte("file")) {
					continue
				}
				id := FileIdentity{Device: d.Uint64(row), Inode: i.Uint64(row)}
				if _, ok := (*ids)[id]; ok {
					continue
				}
				if len(*ids) >= limit {
					return du.ErrInodeLimit
				}
				if *ids == nil {
					*ids = map[FileIdentity]struct{}{}
				}
				(*ids)[id] = struct{}{}
			}
			return nil
		},
		Merge: func(into, from *map[FileIdentity]struct{}) {
			if *into == nil {
				*into = map[FileIdentity]struct{}{}
			}
			for id := range *from {
				if len(*into) > limit {
					break
				}
				(*into)[id] = struct{}{}
			}
		},
	}
	spans := plan.InputRowSpans()
	values, err := seekparquet.FoldRows(ctx, inv.sp, spans, fold, seekparquet.FoldOptions{Workers: 4}, nil)
	if err != nil {
		return err
	}
	for index, result := range values {
		if result.Status == seekparquet.FoldUnknown {
			// A just-opened part may not yet have established its row positions.
			checked, err := seekparquet.FoldRows(ctx, inv.sp, spans[index:index+1], fold, seekparquet.FoldOptions{Workers: 4, CheckKeys: true}, nil)
			if err != nil {
				return err
			}
			result = checked[0]
		}
		if result.Status != seekparquet.FoldExact {
			return invalid("file link evidence is incomplete")
		}
		for id := range result.Value {
			wanted[id] = struct{}{}
			if len(wanted) > limit {
				return du.ErrInodeLimit
			}
		}
	}
	return nil
}

func (o *Overlay) aliasParts(ctx context.Context, selection seekparquet.Selection, read func(*Inventory, overlay.Binding, seekparquet.Selection) error) error {
	return o.version.Visit(ctx, selection, func(b overlay.Binding, s seekparquet.Selection) error {
		if b.Source == "" {
			return nil
		}
		inv, release, err := o.resolve(ctx, b.Source)
		if err != nil {
			return err
		}
		if release != nil {
			defer release()
		}
		if inv == nil || !inv.rows.local {
			return invalid("an overlay source is not a local inventory")
		}
		return read(inv, b, s)
	})
}

// WalkMeasure walks the requested scope with its shared inode figures for a
// tally. Raw Lookup and Walk return each name's original observation.
func (o *Overlay) WalkMeasure(ctx context.Context, request listing.WalkRequest, limit int, eligible func([]byte) (bool, error), emit func(listing.WalkBatch) error) (listing.WalkSummary, error) {
	stats, err := o.AliasStats(ctx, request.Prefix, limit, eligible)
	if err != nil {
		return listing.WalkSummary{}, err
	}
	if stats == nil {
		return o.Walk(ctx, request, emit)
	}
	return o.Walk(ctx, request, func(b listing.WalkBatch) error {
		for i := range b.Entries {
			b.Entries[i] = stats.ForTally(b.Entries[i])
		}
		return emit(b)
	})
}
