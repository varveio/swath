// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !linux && !darwin

package localfs

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/reader/listing"
)

// errHeldUnsupported: a held root is listed on Linux and macOS only.
var errHeldUnsupported = fmt.Errorf("localfs: a held root is listed on Linux and macOS only: %w", errors.ErrUnsupported)

// OpenDir is not supported here (errors.ErrUnsupported).
func OpenDir(*os.File, string, Options) (*Opened, error) { return nil, errHeldUnsupported }

// OpenHeld is not supported here (errors.ErrUnsupported).
func OpenHeld(*os.File, string, string, Options, func(code, msg string)) (*Opened, error) {
	return nil, errHeldUnsupported
}

// Lookup is not supported here (errors.ErrUnsupported).
func (o *Opened) Lookup(context.Context, string) (LookupResult, error) {
	return LookupResult{}, errHeldUnsupported
}

// OpenLive is not supported here: a held root is listed on Linux and
// macOS only (listing.ErrUnsupported).
func OpenLive(*os.File) (live.Store, error) {
	return nil, errLiveUnsupported
}

var errLiveUnsupported = fmt.Errorf("%w: a local source lists on Linux and macOS only", listing.ErrUnsupported)

// Live is a held directory's live store, which OpenLive does not open
// here.
type Live struct{}

// OpenRows is not supported here (listing.ErrUnsupported).
func OpenRows(live.Store, Options) (*Live, error) { return nil, errLiveUnsupported }

// WalkRows is not supported here (listing.ErrUnsupported).
func (*Live) WalkRows(context.Context, listing.WalkRequest, func(listing.WalkBatch) error, func([]Row)) (listing.WalkSummary, error) {
	return listing.WalkSummary{}, errLiveUnsupported
}

// LookupRow is not supported here (listing.ErrUnsupported).
func (*Live) LookupRow(context.Context, string) (LookupResult, error) {
	return LookupResult{}, errLiveUnsupported
}

// WalkDescended is not supported here (listing.ErrUnsupported).
func (*Live) WalkDescended(context.Context, listing.WalkRequest, func(listing.WalkBatch) error, func([]Row)) ([]Restated, listing.WalkSummary, error) {
	return nil, listing.WalkSummary{}, errLiveUnsupported
}

// SameDirectory is not supported here (listing.ErrUnsupported).
func (*Live) SameDirectory(string) (bool, error) { return false, errLiveUnsupported }
