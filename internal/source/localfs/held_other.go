// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !linux && !darwin && !windows

package localfs

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/reader/listing"
)

// errHeldUnsupported is returned on platforms without held-root support.
var errHeldUnsupported = fmt.Errorf("localfs: a held root is listed on Linux, macOS and Windows only: %w", errors.ErrUnsupported)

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

// OpenLive is not supported here (listing.ErrUnsupported).
func OpenLive(*os.File) (live.Store, error) {
	return nil, fmt.Errorf("%w: a local source lists on Linux, macOS and Windows only", listing.ErrUnsupported)
}

// OpenAbsoluteDirectory is not supported here (listing.ErrUnsupported).
func OpenAbsoluteDirectory(ctx context.Context, _ string, _ bool) (*os.File, error) {
	if err := ctx.Err(); err != nil {
		return nil, err
	}
	return nil, fmt.Errorf("%w: %w", listing.ErrUnsupported, errHeldUnsupported)
}
