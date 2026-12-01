// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package live

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/varveio/swath/reader/listing"
)

// Description holds the placement and request destination of an opened source.
type Description struct {
	// Location is the provider's placement code.
	Location string
	// LocationKind is the provider's placement classification.
	LocationKind string
	// ExtraLocations lists individual members of a placement.
	ExtraLocations []string
	// RequestURL is the destination configured for the source.
	RequestURL *url.URL
}

type bucketPlacement interface {
	Placement(context.Context) (Description, error)
}

// Describe answers source.Source.Describe.
func (s *Source) Describe(ctx context.Context) (Description, error) {
	if err := ctx.Err(); err != nil {
		return Description{}, err
	}

	var d Description
	if s.requestURL != nil {
		u, err := s.requestURL(ctx)
		if err != nil {
			return Description{}, failure(ctx, fmt.Errorf("%w: %w", listing.ErrUnavailable, err))
		}
		d.RequestURL = u
	}
	if store, ok := s.store.(bucketPlacement); ok {
		placement, err := store.Placement(ctx)
		if err != nil {
			return Description{}, failure(ctx, err)
		}
		d.Location = strings.ToLower(placement.Location)
		d.LocationKind = strings.ToLower(placement.LocationKind)
		if len(placement.ExtraLocations) > 0 {
			d.ExtraLocations = make([]string, len(placement.ExtraLocations))
			for i, location := range placement.ExtraLocations {
				d.ExtraLocations[i] = strings.ToLower(location)
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return Description{}, err
	}
	return d, nil
}
