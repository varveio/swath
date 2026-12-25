// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"fmt"
	"slices"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/sorted"
)

// newOrder is the import's sorted.Encoder.Order: one row a key for current
// objects, a key's versions together for versions.
func (im *job) newOrder(emit func([]Row) error) sorted.Order[Object] {
	if !im.schema.Groups {
		return sorted.Ascending(emit)
	}
	o := &orderer{emit: emit}
	return sorted.Order[Object]{Add: o.add, Flush: o.flush}
}

// orderer checks the keys of a run's versions do not descend, gathers each
// key's rows and hands them on in compareVersions' order (whatever order the
// input gave them), a version ID at most once a key.
type orderer struct {
	emit  func([]Row) error
	out   sorted.Batch[Object]
	group []Row // of one key
}

func (o *orderer) add(rows []Row) error {
	for i := range rows {
		r := &rows[i]
		if len(o.group) > 0 {
			switch prev := o.group[0].Key; {
			case r.Key < prev:
				return &importer.OrderError{Prev: prev, Key: r.Key}
			case r.Key > prev:
				if err := o.closeGroup(); err != nil {
					return err
				}
			}
		}
		o.group = append(o.group, *r)
	}
	return nil
}

func (o *orderer) closeGroup() error {
	g := o.group
	if len(g) > 1 {
		if id, ok := repeatedVersion(g); ok {
			return fmt.Errorf("%w: key %.64q, version ID %q", importer.ErrDuplicateVersion, g[0].Key, id)
		}
		slices.SortStableFunc(g, func(a, b Row) int { return compareVersions(&a.Data, &b.Data) })
	}
	for _, r := range g {
		if err := o.out.Push(r, o.emit); err != nil {
			return err
		}
	}
	clear(g)
	o.group = g[:0]
	return nil
}

// repeatedVersion is a version ID two of a key's rows share, wherever
// they are among its rows: compareVersions puts two rows of one ID apart
// when their times or latest flags differ.
func repeatedVersion(g []Row) (string, bool) {
	if len(g) <= 8 {
		for i := range g {
			for j := range i {
				if g[i].Data.VersionID == g[j].Data.VersionID {
					return g[i].Data.VersionID, true
				}
			}
		}
		return "", false
	}
	seen := make(map[string]struct{}, len(g))
	for i := range g {
		id := g[i].Data.VersionID
		if _, ok := seen[id]; ok {
			return id, true
		}
		seen[id] = struct{}{}
	}
	return "", false
}

// flush hands on the rows held back: the last group and the last batch.
func (o *orderer) flush() error {
	if err := o.closeGroup(); err != nil {
		return err
	}
	return o.out.Flush(o.emit)
}
