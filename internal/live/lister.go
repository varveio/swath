// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package live

import (
	"context"
	"errors"
	"fmt"
	"strings"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/reader"
)

// Lister is a Store whose keys the lister lists. A store implements it in
// its own package, over the client or handle and the options it was
// opened with; a package of this module that knows no provider asks an
// opened source's store for it (Source.Store), and so links none.
type Lister interface {
	// OpenListing opens the lister's listing of the keys that begin with
	// prefix, as the provider's own opener opens it for the command: the
	// same choice of engine, and the rows a listing of the store writes.
	// workers is the listing's concurrency, 0 for the store's default.
	// as is the metadata of a saved listing of the store: the listing
	// reads the metadata tier and the optional columns it records. A
	// saved listing that is not one of this store's, or whose settings
	// the opener does not reproduce, is ErrNotAsListed. Nothing is listed
	// until the listing runs.
	OpenListing(ctx context.Context, prefix string, workers int, as reader.Metadata) (bind.Listing, error)
}

// ErrNotAsListed means a store's lister does not list as a saved listing
// was listed: the listing is of another store or kind of store, or
// records a metadata tier or a column the store's opener does not read.
var ErrNotAsListed = errors.New("the source does not list as the saved listing was listed")

// ObjectsOf is the optional columns m, a saved listing's metadata,
// records it collected, for an object store's bucket or container:
// schemaID is the schema of the store's current objects, kind its
// listings' source.kind, uriRoot the start of their source.uri up to the
// bucket or container ("s3://bucket") and container their
// source.container. A listing of another schema (of versions), of another
// store, or one that records a metadata tier or no list of columns, is
// ErrNotAsListed. An endpoint, which a manifest does not record, is not
// compared.
func ObjectsOf(m reader.Metadata, schemaID, kind, uriRoot, container string) ([]string, error) {
	if string(m.SchemaID) != schemaID {
		return nil, fmt.Errorf("%w: its schema is %s, the source lists %s", ErrNotAsListed, m.SchemaID, schemaID)
	}
	src := m.Source
	if src == nil || src.Kind == nil || *src.Kind != kind || src.Container == nil || *src.Container != container || src.URI == nil {
		return nil, fmt.Errorf("%w: it is not a listing of the source's bucket", ErrNotAsListed)
	}
	rest, ok := strings.CutPrefix(*src.URI, uriRoot)
	if !ok || rest != "" && rest[0] != '/' && rest[0] != '?' {
		return nil, fmt.Errorf("%w: it is not a listing of the source's bucket", ErrNotAsListed)
	}

	c := m.Collected
	switch {
	case c == nil || c.Columns == nil:
		return nil, fmt.Errorf("%w: its manifest records no list of collected columns", ErrNotAsListed)
	case c.Metadata != nil:
		return nil, fmt.Errorf("%w: an object store's listing records a metadata tier (%s)", ErrNotAsListed, *c.Metadata)
	}
	return c.Columns, nil
}
