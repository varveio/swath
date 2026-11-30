// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package live

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// RowWalk is a provider's walk of a prefix that also hands each batch's
// rows, every column a listing writes, to rows before emit receives its
// entries (a provider's WalkRows).
type RowWalk[P any] func(ctx context.Context, req listing.WalkRequest, emit func(listing.WalkBatch) error, rows func([]schema.Row[P])) (listing.WalkSummary, error)

// ObjectRefresh is the RefreshKind of an object store's listings of
// current objects, with one provider's rows (payload P): for the prefix
// "p" it replaces every key that begins with "p", one half-open key
// range, from one complete walk. A provider's store returns one, set
// from its own facts.
type ObjectRefresh[P any] struct {
	// Schema is the provider's current-object schema.
	Schema *schema.Schema[P]
	// SourceKind is the manifest's source.kind of the provider's
	// listings, URIRoot the start of their source.uri up to the bucket or
	// container ("s3://bucket"), and Container their source.container.
	SourceKind, URIRoot, Container string
	// Walk is the provider's walk with the rows of a listing that
	// collected columns: an optional column it does not read is
	// ErrRefreshIncompatible.
	Walk func(columns []string) (RowWalk[P], error)
}

// Collected is the set of optional columns a listing collected (columns),
// each one of known, the provider's: a collected column not among them is
// one a walk does not read, ErrRefreshIncompatible.
func Collected(columns []string, known ...string) (map[string]bool, error) {
	out := map[string]bool{}
	for _, c := range columns {
		if !slices.Contains(known, c) {
			return nil, fmt.Errorf("%w: a refresh does not read the column %q", ErrRefreshIncompatible, c)
		}
		out[c] = true
	}
	return out, nil
}

// Replaced is the one key range a refresh of prefix replaces: every key
// that begins with it. A prefix that is not UTF-8, which no object key is,
// is listing.ErrInvalidRequest.
func (k *ObjectRefresh[P]) Replaced(prefix string, budget int64) ([]KeyRange, int64, error) {
	if !utf8.ValidString(prefix) || strings.IndexByte(prefix, 0) >= 0 {
		return nil, 0, fmt.Errorf("%w: an object store's prefix is UTF-8 without a NUL byte", listing.ErrInvalidRequest)
	}
	held := 2 * int64(len(prefix))
	if held > budget {
		return nil, 0, fmt.Errorf("%w: the replaced key range alone", ErrRefreshBudget)
	}
	// A UTF-8 prefix does not end in 0xff, so the range has an end.
	return []KeyRange{PrefixRange(prefix)}, held, nil
}

// Filtered admits no filter: every filter an object listing records
// leaves out keys that a walk of the prefix lists.
func (k *ObjectRefresh[P]) Filtered(reader.Filter) bool { return false }

// Read refuses a listing that is not the provider's listing of current
// objects of the store's bucket, whose scope does not hold prefix, or that
// collected a column or tier a walk here does not read, and otherwise
// reads prefix with the listing's columns (objectCapture).
func (k *ObjectRefresh[P]) Read(ctx context.Context, m reader.Metadata, prefix string, budget int64, workers int, emit func(listing.WalkBatch) error) (RefreshRead, error) {
	c, err := k.admit(m, prefix, budget)
	if err != nil {
		return RefreshRead{}, err
	}
	return c.read(ctx, workers, emit)
}

// admit is Read's refusal, and the capture of prefix that reads the
// listing's columns.
func (k *ObjectRefresh[P]) admit(m reader.Metadata, prefix string, budget int64) (*objectCapture[P], error) {
	if string(m.SchemaID) != k.Schema.ID {
		return nil, fmt.Errorf("%w: the listing's schema is %s, a refresh of this source writes %s", ErrRefreshIncompatible, m.SchemaID, k.Schema.ID)
	}
	if !k.same(m.Source) {
		return nil, fmt.Errorf("%w: the listing is not of the source's bucket", ErrRefreshIncompatible)
	}
	if err := scopeHolds(m.Scope, prefix); err != nil {
		return nil, err
	}

	c := m.Collected
	switch {
	case c == nil || c.Columns == nil:
		return nil, fmt.Errorf("%w: the manifest records no list of collected columns", ErrRefreshIncompatible)
	case c.Metadata != nil:
		return nil, fmt.Errorf("%w: an object store's listing records a metadata tier (%s)", ErrRefreshIncompatible, *c.Metadata)
	}
	walk, err := k.Walk(c.Columns)
	if err != nil {
		return nil, err
	}
	return &objectCapture[P]{prefix: prefix, schema: k.Schema, walk: walk, remaining: budget}, nil
}

// same reports whether src, a listing's source as its manifest records
// it, is the store's bucket: the same kind and container, and a URI that
// names it (for Azure the account too). An endpoint, which a manifest
// does not record, is not compared.
func (k *ObjectRefresh[P]) same(src *reader.SourceInfo) bool {
	if src == nil || src.Kind == nil || *src.Kind != k.SourceKind || src.Container == nil || *src.Container != k.Container || src.URI == nil {
		return false
	}
	rest, ok := strings.CutPrefix(*src.URI, k.URIRoot)
	return ok && (rest == "" || rest[0] == '/' || rest[0] == '?')
}

// scopeHolds refuses, with ErrRefreshIncompatible, a listing whose scope
// does not hold every key that begins with prefix: the whole bucket does;
// a listing of the prefix "p" holds the refresh of a prefix that begins
// with "p", whose keys are all in its scope.
func scopeHolds(s *reader.Scope, prefix string) error {
	switch {
	case s == nil || s.Kind == nil:
		return fmt.Errorf("%w: the manifest records no scope", ErrRefreshIncompatible)
	case *s.Kind == "whole":
		return nil
	case *s.Kind == "prefix" && (s.Prefix == nil || strings.HasPrefix(prefix, *s.Prefix)):
		return nil
	}
	return fmt.Errorf("%w: the listing's scope does not hold the prefix", ErrRefreshIncompatible)
}

// objectCapture retains the rows of one walk of an object store's prefix,
// each with every column a listing of the same objects writes. It is
// used once, by read.
type objectCapture[P any] struct {
	prefix string
	schema *schema.Schema[P]
	walk   RowWalk[P]

	// mu guards what the walk's workers retain.
	mu        sync.Mutex
	remaining int64
	rows      []schema.Row[P]
	err       error
}

// read walks the prefix once with workers, handing emit every batch, and
// returns the rows to write, in key order, with the walk's window for the
// one replaced range.
func (c *objectCapture[P]) read(ctx context.Context, workers int, emit func(listing.WalkBatch) error) (RefreshRead, error) {
	summary, walkErr := c.walk(ctx, listing.WalkRequest{Prefix: []byte(c.prefix), Workers: workers}, emit, c.take)
	out := RefreshRead{Summary: summary}
	if err := c.check(summary, walkErr); err != nil {
		return out, err
	}

	out.Absent = len(c.rows) == 0
	out.Windows = []Window{{*summary.Evidence.Started, *summary.Evidence.Finished}}
	out.Schema, out.Rows = schema.Erase(c.schema, c.rows)
	return out, nil
}

// take retains copies of a batch of the walk's rows, until one of them
// disqualifies the capture, which then drops its rows and keeps the
// error; the walk goes on. It is called concurrently from the walk's
// workers.
func (c *objectCapture[P]) take(rows []schema.Row[P]) {
	c.mu.Lock()
	defer c.mu.Unlock()

	for i := 0; c.err == nil && i < len(rows); i++ {
		r := &rows[i]
		charge := 128 + int64(len(r.Key)) + c.schema.Heap(&r.Data)
		switch {
		case !strings.HasPrefix(r.Key, c.prefix):
			c.err = fmt.Errorf("%w: a row is outside the prefix", listing.ErrInvalidRequest)
		case charge > c.remaining:
			c.err = ErrRefreshBudget
		default:
			c.remaining -= charge
		}
	}
	if c.err != nil {
		c.rows = nil
		return
	}
	c.rows = append(c.rows, c.schema.Detach(rows)...)
}

// check refuses a walk that is not evidence of the prefix's whole content:
// one that failed (a source that cannot be walked as the listing was, a
// Cloudflare R2 bucket or an Azure hierarchical namespace,
// ErrRefreshIncompatible; any other failure ErrRefreshIncomplete), did not
// finish, handed on an Unread or has rows unlocated. A capture the walk
// disqualified returns that error. It sorts the retained rows: the walk
// hands each range's rows in order, no key twice (Count), and the ranges
// in no order.
func (c *objectCapture[P]) check(summary listing.WalkSummary, walkErr error) error {
	if c.err != nil {
		return c.err
	}
	e := summary.Evidence
	switch {
	case errors.Is(walkErr, listing.ErrUnsupported):
		return fmt.Errorf("%w: %w", ErrRefreshIncompatible, walkErr)
	case walkErr != nil:
		return fmt.Errorf("%w: %w", ErrRefreshIncomplete, walkErr)
	case e.Started == nil || e.Finished == nil || e.Finished.Before(*e.Started) || len(e.Scope) != 0:
		return ErrRefreshIncomplete
	case !summary.Complete || summary.Unread != 0 || e.Unlocated == nil || *e.Unlocated != 0 || summary.Entries != int64(len(c.rows)):
		return ErrRefreshIncomplete
	}

	slices.SortFunc(c.rows, func(a, b schema.Row[P]) int { return strings.Compare(a.Key, b.Key) })
	return nil
}
