// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"context"
	"encoding/json"
	"errors"
	"slices"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"
	"github.com/varveio/seekparquet/go/experimental/overlay"
	"github.com/varveio/swath/reader/listing"
)

// FileIdentity identifies a local file as observed within an acquisition.
type FileIdentity struct {
	Device, Inode uint64
}

// AcquiredRow owns one visible physical row and its acquisition evidence.
type AcquiredRow struct {
	Entry    listing.Entry
	Source   string
	Finished time.Time
}

// AcquiredRows reads disjoint selections. Nil identities selects every row;
// a non-nil set selects matching device/inode pairs regardless of link count
// or kind. A false completion leaves no usable rows. The limits bound rows
// and retained key and link-target bytes across all selections.
func (o *Overlay) AcquiredRows(ctx context.Context, selections []seekparquet.Selection, identities map[FileIdentity]struct{}, limit, byteLimit int) ([]AcquiredRow, bool, error) {
	if limit < 0 || byteLimit < 0 {
		return nil, false, invalid("negative acquired row limit")
	}
	if identities != nil && len(identities) == 0 {
		return nil, true, nil
	}
	var rows []AcquiredRow
	left := byteLimit
	errIncomplete := errors.New("matching rows cannot be bounded completely")
	for _, selection := range selections {
		err := o.aliasParts(ctx, selection, func(inv *Inventory, binding overlay.Binding, clipped seekparquet.Selection) error {
			var evidence listing.Evidence
			if err := json.Unmarshal(binding.Evidence, &evidence); err != nil {
				return err
			}
			if evidence.Unlocated == nil || *evidence.Unlocated != 0 || evidence.Started == nil || evidence.Finished == nil || evidence.Finished.Before(*evidence.Started) {
				return errIncomplete
			}

			spans, exact, err := matchingFileSpans(ctx, inv, clipped, identities)
			if err != nil {
				return err
			}
			if !exact {
				return errIncomplete
			}
			if len(spans) == 0 {
				return nil
			}
			plan, err := inv.sp.PlanRows(ctx, spans, inv.rows.columns, nil)
			if err != nil {
				return err
			}
			d := decoder{rows: inv.rows}
			return plan.Scan(ctx, nil, func(b *seekparquet.Batch) error {
				dev, ino := b.Column(slotDevice), b.Column(slotInode)
				link := b.Column(slotLinkTarget)
				if err := present(link, "link_target", seekparquet.KindByteArray); err != nil {
					return err
				}
				if identities != nil {
					if err := present(dev, "dev", seekparquet.KindInt64); err != nil {
						return err
					}
					if err := present(ino, "inode", seekparquet.KindInt64); err != nil {
						return err
					}
				}
				for i := range b.Len() {
					if identities != nil {
						if dev.IsNull(i) || ino.IsNull(i) {
							continue
						}
						if _, ok := identities[FileIdentity{dev.Uint64(i), ino.Uint64(i)}]; !ok {
							continue
						}
					}
					size := len(b.Key(i))
					if !link.IsNull(i) {
						size += len(link.Bytes(i))
					}
					if len(rows) >= limit || size > left {
						return errIncomplete
					}
					physical := b.Row(i)
					entry, err := d.entry(ownedRow(&physical))
					if err != nil {
						return err
					}
					left -= size
					rows = append(rows, AcquiredRow{Entry: entry, Source: binding.Source, Finished: *evidence.Finished})
				}
				return nil
			})
		})
		if errors.Is(err, errIncomplete) {
			return nil, false, nil
		}
		if err != nil {
			return nil, false, err
		}
	}
	return rows, true, nil
}

// matchingFileSpans reads only identity values to choose which shards need
// keys and stat fields. A second pass rechecks each candidate row individually.
func matchingFileSpans(ctx context.Context, inv *Inventory, selection seekparquet.Selection, wanted map[FileIdentity]struct{}) ([]seekparquet.RowSpan, bool, error) {
	plan, err := inv.sp.Plan(ctx, []seekparquet.Selection{selection}, nil, nil)
	if err != nil {
		return nil, false, err
	}
	if wanted == nil {
		return plan.InputRowSpans(), true, nil
	}
	shards, err := plan.Split(ctx, 32, nil)
	if err != nil {
		return nil, false, err
	}
	var spans []seekparquet.RowSpan
	for _, shard := range shards {
		spans = append(spans, shard.InputRowSpans()...)
	}
	fold := seekparquet.Fold[bool]{
		Columns: []string{"dev", "inode"},
		Add: func(hit *bool, b *seekparquet.ValueBatch) error {
			dev, ino := b.Column(0), b.Column(1)
			if err := present(dev, "dev", seekparquet.KindInt64); err != nil {
				return err
			}
			if err := present(ino, "inode", seekparquet.KindInt64); err != nil {
				return err
			}
			if !*hit {
				for i := range b.Len() {
					if !dev.IsNull(i) && !ino.IsNull(i) {
						if _, ok := wanted[FileIdentity{dev.Uint64(i), ino.Uint64(i)}]; ok {
							*hit = true
							break
						}
					}
				}
			}
			return nil
		},
		Merge: func(dst, src *bool) { *dst = *dst || *src },
	}
	values, err := seekparquet.FoldRows(ctx, inv.sp, spans, fold, seekparquet.FoldOptions{Workers: 4}, nil)
	if err != nil || len(values) != len(spans) {
		return nil, false, err
	}
	var chosen []seekparquet.RowSpan
	for i, result := range values {
		if result.Status != seekparquet.FoldExact {
			return nil, false, nil
		}
		if result.Value {
			chosen = append(chosen, spans[i])
		}
	}
	return chosen, true, nil
}

// TallyAcquiredRows prepares a bounded set of physical rows for one aggregate.
// It applies the same acquisition winner as AliasStats and returns rows in key
// order for du's ordinary single-acquisition handling. Raw facts stay intact.
func TallyAcquiredRows(rows []AcquiredRow) []listing.Entry {
	groups := make(map[FileIdentity]*aliasScope)
	for i := range rows {
		row := &rows[i]
		e := &row.Entry
		if e.Kind != listing.KindFile || e.Device == nil || e.Inode == nil || e.Links == nil || *e.Links == 0 {
			continue
		}
		id := FileIdentity{Device: *e.Device, Inode: *e.Inode}
		group := groups[id]
		if group == nil {
			group = &aliasScope{}
			groups[id] = group
		}
		group.observe(&aliasVersion{source: row.Source, finished: row.Finished, entry: e})
	}
	entries := make([]listing.Entry, 0, len(rows))
	for _, row := range rows {
		e := row.Entry
		if e.Kind == listing.KindFile && e.Device != nil && e.Inode != nil && e.Links != nil && *e.Links != 0 {
			group := groups[FileIdentity{Device: *e.Device, Inode: *e.Inode}]
			if group.mixed && group.multipleLinks {
				e = tallyStat(e, group.winner.entry)
			}
		}
		entries = append(entries, e)
	}
	slices.SortFunc(entries, func(a, b listing.Entry) int { return bytes.Compare(a.Key, b.Key) })
	return entries
}
