// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"sync"
	"unicode/utf8"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source/azblob"
	"github.com/varveio/swath/internal/source/gcs"
	"github.com/varveio/swath/internal/source/s3"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// rowWalk is a provider's walk of a prefix that also hands each batch's
// rows, every column a listing writes, to rows before emit receives its
// entries (the providers' WalkRows).
type rowWalk[P any] func(ctx context.Context, req listing.WalkRequest, emit func(listing.WalkBatch) error, rows func([]schema.Row[P])) (listing.WalkSummary, error)

// objectKind is the refresh of a key prefix of an object store's listing
// of current objects, with one provider's rows (payload P).
type objectKind[P any] struct {
	// schema is the provider's current-object schema.
	schema *schema.Schema[P]
	// sourceKind is the manifest's source.kind of the provider's listings,
	// uriRoot the start of their source.uri up to the bucket or container
	// ("s3://bucket"), and container their source.container.
	sourceKind, uriRoot, container string
	// walk is the provider's walk with the rows of a listing that collected
	// columns: an optional column it does not read is
	// ErrIncompatibleDataset.
	walk func(columns []string) (rowWalk[P], error)
}

// objectKindOf is the object kind when s is the store of a bucket or
// container source/s3, source/gcs or source/azblob opened.
func objectKindOf(s live.Store) (kind, bool) {
	switch s := s.(type) {
	case *s3.Live:
		return &objectKind[s3.Object]{schema: &s3.Schema, sourceKind: "s3", uriRoot: "s3://" + s.Bucket(), container: s.Bucket(),
			walk: func(columns []string) (rowWalk[s3.Object], error) {
				got, err := collects(columns, "owner_id", "owner_display_name")
				if err != nil {
					return nil, err
				}
				owner := got["owner_id"]
				if got["owner_display_name"] != owner {
					return nil, fmt.Errorf("%w: the listing collected one owner column", ErrIncompatibleDataset)
				}
				return func(ctx context.Context, req listing.WalkRequest, emit func(listing.WalkBatch) error, rows func([]s3.Row)) (listing.WalkSummary, error) {
					return s.WalkRows(ctx, req, owner, emit, rows)
				}, nil
			}}, true
	case *gcs.Live:
		return &objectKind[gcs.Object]{schema: &gcs.Schema, sourceKind: "gcs", uriRoot: "gs://" + s.Bucket(), container: s.Bucket(),
			walk: func(columns []string) (rowWalk[gcs.Object], error) {
				if _, err := collects(columns); err != nil {
					return nil, err
				}
				return s.WalkRows, nil
			}}, true
	case *azblob.Live:
		account, container := s.Container()
		return &objectKind[azblob.Object]{schema: &azblob.Schema, sourceKind: "azure", uriRoot: "az://" + account + "/" + container, container: container,
			walk: func(columns []string) (rowWalk[azblob.Object], error) {
				got, err := collects(columns, "metadata", "tags", "immutability_policy_until", "immutability_policy_mode", "legal_hold")
				if err != nil {
					return nil, err
				}
				f := azblob.Fetch{Metadata: got["metadata"], Tags: got["tags"], Immutability: got["legal_hold"]}
				if got["immutability_policy_until"] != f.Immutability || got["immutability_policy_mode"] != f.Immutability {
					return nil, fmt.Errorf("%w: the listing collected part of the immutability columns", ErrIncompatibleDataset)
				}
				return func(ctx context.Context, req listing.WalkRequest, emit func(listing.WalkBatch) error, rows func([]azblob.Row)) (listing.WalkSummary, error) {
					return s.WalkRows(ctx, req, f, emit, rows)
				}, nil
			}}, true
	}
	return nil, false
}

// collects is the set of optional columns the listing collected
// (columns), each one of known, the provider's: a collected column not
// among them is one a walk here does not read, ErrIncompatibleDataset.
func collects(columns []string, known ...string) (map[string]bool, error) {
	out := map[string]bool{}
	for _, c := range columns {
		if !slices.Contains(known, c) {
			return nil, fmt.Errorf("%w: a refresh does not read the column %q", ErrIncompatibleDataset, c)
		}
		out[c] = true
	}
	return out, nil
}

// replaced is the one key range a refresh of prefix replaces: every key
// that begins with it. A prefix that is not UTF-8, which no object key is,
// is listing.ErrInvalidRequest.
func (k *objectKind[P]) replaced(prefix string, budget int64) ([]keyRange, int64, error) {
	if !utf8.ValidString(prefix) || strings.IndexByte(prefix, 0) >= 0 {
		return nil, 0, fmt.Errorf("%w: an object store's prefix is UTF-8 without a NUL byte", listing.ErrInvalidRequest)
	}
	held := 2 * int64(len(prefix))
	if held > budget {
		return nil, 0, fmt.Errorf("%w: the replaced key range alone", ErrRowBudgetExceeded)
	}
	// A UTF-8 prefix does not end in 0xff, so the range has an end.
	return []keyRange{keysWithPrefix(prefix)}, held, nil
}

// filtered admits no filter: every filter an object listing records
// leaves out keys that a walk of the prefix lists.
func (k *objectKind[P]) filtered(reader.Filter) bool { return false }

// admit refuses a listing that is not the provider's listing of current
// objects of the store's bucket, whose scope does not hold prefix, or that
// collected a column or tier a walk here does not read, and returns the
// read of prefix with the listing's columns.
func (k *objectKind[P]) admit(m reader.Metadata, prefix string, budget int64) (walker, error) {
	if string(m.SchemaID) != k.schema.ID {
		return nil, fmt.Errorf("%w: the listing's schema is %s, a refresh of this source writes %s", ErrIncompatibleDataset, m.SchemaID, k.schema.ID)
	}
	if !k.same(m.Source) {
		return nil, fmt.Errorf("%w: the listing is not of the source's bucket", ErrIncompatibleDataset)
	}
	if err := scopeHolds(m.Scope, prefix); err != nil {
		return nil, err
	}

	c := m.Collected
	switch {
	case c == nil || c.Columns == nil:
		return nil, fmt.Errorf("%w: the manifest records no list of collected columns", ErrIncompatibleDataset)
	case c.Metadata != nil:
		return nil, fmt.Errorf("%w: an object store's listing records a metadata tier (%s)", ErrIncompatibleDataset, *c.Metadata)
	}
	walk, err := k.walk(c.Columns)
	if err != nil {
		return nil, err
	}
	return &objectCapture[P]{prefix: prefix, schema: k.schema, walk: walk, remaining: budget}, nil
}

// same reports whether src, a listing's source as its manifest records
// it, is the store's bucket: the same kind and container, and a URI that
// names it (for Azure the account too). An endpoint, which a manifest
// does not record, is not compared.
func (k *objectKind[P]) same(src *reader.SourceInfo) bool {
	if src == nil || src.Kind == nil || *src.Kind != k.sourceKind || src.Container == nil || *src.Container != k.container || src.URI == nil {
		return false
	}
	rest, ok := strings.CutPrefix(*src.URI, k.uriRoot)
	return ok && (rest == "" || rest[0] == '/' || rest[0] == '?')
}

// scopeHolds refuses, with ErrIncompatibleDataset, a listing whose scope
// does not hold every key that begins with prefix: the whole bucket does;
// a listing of the prefix "p" holds the refresh of a prefix that begins
// with "p", whose keys are all in its scope.
func scopeHolds(s *reader.Scope, prefix string) error {
	switch {
	case s == nil || s.Kind == nil:
		return fmt.Errorf("%w: the manifest records no scope", ErrIncompatibleDataset)
	case *s.Kind == "whole":
		return nil
	case *s.Kind == "prefix" && (s.Prefix == nil || strings.HasPrefix(prefix, *s.Prefix)):
		return nil
	}
	return fmt.Errorf("%w: the listing's scope does not hold the prefix", ErrIncompatibleDataset)
}

// objectCapture retains the rows of one walk of an object store's prefix,
// each with every column a listing of the same objects writes. It is
// used once, by read (walker).
type objectCapture[P any] struct {
	prefix string
	schema *schema.Schema[P]
	walk   rowWalk[P]

	// mu guards what the walk's workers retain.
	mu        sync.Mutex
	remaining int64
	rows      []schema.Row[P]
	err       error
}

// read walks the prefix once with workers, handing emit every batch, and
// returns the rows to write, in key order, with the walk's window for the
// one replaced range.
func (c *objectCapture[P]) read(ctx context.Context, workers int, emit func(listing.WalkBatch) error) (reading, error) {
	var emitErr error
	hand := func(b listing.WalkBatch) error {
		if emit == nil {
			return nil
		}
		emitErr = emit(b)
		return emitErr
	}
	summary, walkErr := c.walk(ctx, listing.WalkRequest{Prefix: []byte(c.prefix), Workers: workers}, hand, c.take)
	out := reading{summary: summary}
	if emitErr != nil {
		return out, emitErr
	}
	if err := c.check(summary, walkErr); err != nil {
		return out, err
	}

	rows := c.rows
	out.absent = len(rows) == 0
	out.windows = []window{{*summary.Evidence.Started, *summary.Evidence.Finished}}
	out.write = func(ctx context.Context, d *datasetDir) (seekparquet.Replacement, error) {
		return writePart(ctx, d, c.schema, rows)
	}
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
			c.err = ErrRowBudgetExceeded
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
// ErrIncompatibleDataset; any other failure ErrIncompleteWalk), did not
// finish, handed on an Unread, has rows unlocated or a key twice. A
// capture the walk disqualified returns that error. It sorts the retained
// rows.
func (c *objectCapture[P]) check(summary listing.WalkSummary, walkErr error) error {
	if c.err != nil {
		return c.err
	}
	e := summary.Evidence
	switch {
	case errors.Is(walkErr, listing.ErrUnsupported):
		return fmt.Errorf("%w: %w", ErrIncompatibleDataset, walkErr)
	case walkErr != nil:
		return fmt.Errorf("%w: %w", ErrIncompleteWalk, walkErr)
	case e.Started == nil || e.Finished == nil || e.Finished.Before(*e.Started) || len(e.Scope) != 0:
		return ErrIncompleteWalk
	case !summary.Complete || summary.Unread != 0 || e.Unlocated == nil || *e.Unlocated != 0 || summary.Entries != int64(len(c.rows)):
		return ErrIncompleteWalk
	}

	slices.SortFunc(c.rows, func(a, b schema.Row[P]) int { return strings.Compare(a.Key, b.Key) })
	for i := 1; i < len(c.rows); i++ {
		if c.rows[i-1].Key == c.rows[i].Key {
			return fmt.Errorf("%w: the walk repeated a key", ErrIncompleteWalk)
		}
	}
	return nil
}
