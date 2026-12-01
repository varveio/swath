// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package live

import (
	"context"

	"github.com/varveio/swath/reader/listing"
)

// BucketLocation holds the placement facts from a bucket's metadata.
type BucketLocation struct {
	Location      string
	LocationType  string
	DataLocations []string
}

type bucketLocator interface {
	BucketLocation(context.Context) (BucketLocation, error)
}

// BucketLocation answers source.Source.BucketLocation.
func (s *Source) BucketLocation(ctx context.Context) (BucketLocation, error) {
	if err := ctx.Err(); err != nil {
		return BucketLocation{}, err
	}
	store, ok := s.store.(bucketLocator)
	if !ok {
		return BucketLocation{}, listing.ErrUnsupported
	}
	location, err := store.BucketLocation(ctx)
	if err != nil {
		return BucketLocation{}, failure(ctx, err)
	}
	return location, nil
}
