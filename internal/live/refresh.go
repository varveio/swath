// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package live

import (
	"bytes"
	"context"
	"errors"
	"time"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// The classes of a refresh's failures, which package refresh exports as
// its own errors (refresh.ErrIncompleteWalk, ErrRowBudgetExceeded and
// ErrIncompatibleDataset document them).
var (
	ErrRefreshIncomplete   = errors.New("refresh: the walk does not prove the prefix's content")
	ErrRefreshBudget       = errors.New("refresh: the rows exceeded the byte budget")
	ErrRefreshIncompatible = errors.New("refresh: the listing cannot take a refresh")
)

// Refreshable is a Store whose listings package refresh can refresh: a
// store implements it in its own package, where its rows' type lives, and
// package refresh asks an opened source's store for it, so it knows no
// provider and links none.
type Refreshable interface {
	// RefreshKind is how a refresh of the store's listings goes.
	RefreshKind() RefreshKind
}

// RefreshKind is what a refresh does that depends on the kind of its
// source: which key ranges a prefix names, which listings it takes and
// the walk that reads the rows.
type RefreshKind interface {
	// Replaced is the key ranges a refresh of prefix replaces, in key
	// order, and their bytes, which budget must hold: checked before they
	// are built, ErrRefreshBudget. A prefix of the wrong form for the kind
	// is listing.ErrInvalidRequest.
	Replaced(prefix string, budget int64) ([]KeyRange, int64, error)
	// Filtered reports whether a listing filtered by f takes a refresh.
	Filtered(f reader.Filter) bool
	// Admit refuses, with ErrRefreshIncompatible, a listing whose rows a
	// read of prefix does not reproduce, or which the store is not the
	// source of, and returns the read that does, its rows held within
	// budget bytes.
	Admit(m reader.Metadata, prefix string, budget int64) (RefreshWalk, error)
}

// RefreshWalk is one admitted read of a prefix, used once.
type RefreshWalk interface {
	// Read walks the prefix once with workers, handing emit, which may be
	// nil, every batch, and returns what it read. The summary is the
	// walk's whenever the walk ran, also with an error.
	Read(ctx context.Context, workers int, emit func(listing.WalkBatch) error) (RefreshRead, error)
}

// RefreshRead is what a RefreshWalk read.
type RefreshRead struct {
	// Summary is the walk's.
	Summary listing.WalkSummary
	// Absent: the walk found nothing at the prefix.
	Absent bool
	// Windows are when the read that restated each of Replaced's ranges
	// ran, in order.
	Windows []Window
	// Schema and Rows are the rows to write, in strictly ascending key
	// order, each with every column a listing of the same entry writes,
	// as one part (schema.Erase).
	Schema *schema.Schema[schema.Ref]
	Rows   []schema.Row[schema.Ref]
}

// Window is when a read ran.
type Window struct {
	Started, Finished time.Time
}

// KeyRange is the keys from Start, included, to End, excluded; a nil End
// is past every key.
type KeyRange struct {
	Start, End []byte
}

// ExactRange is the range of key alone.
func ExactRange(key string) KeyRange {
	return KeyRange{Start: []byte(key), End: append([]byte(key), 0)}
}

// PrefixRange is the range of every key that begins with p: to the end of
// the keys when no key above p's lacks it (p empty or all 0xff).
func PrefixRange(p string) KeyRange {
	end := []byte(p)
	for len(end) > 0 && end[len(end)-1] == 0xff {
		end = end[:len(end)-1]
	}
	if len(end) == 0 {
		return KeyRange{Start: []byte(p)}
	}
	end[len(end)-1]++
	return KeyRange{Start: []byte(p), End: end}
}

// Overlaps reports whether r and o share a key.
func (r KeyRange) Overlaps(o KeyRange) bool {
	return (o.End == nil || bytes.Compare(r.Start, o.End) < 0) && (r.End == nil || bytes.Compare(o.Start, r.End) < 0)
}
