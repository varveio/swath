// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package objhttp

import (
	"context"

	"github.com/varveio/swath/objfile"
)

// AttemptObserver reports a client's attempts to the objfile.Observer
// their context carries, if any. The command puts none on its contexts; a
// library caller may.
type AttemptObserver struct {
	Provider string   // the name an attempt's error gives the provider
	Codes    []string // the service codes an attempt's error may show
}

// Begin reports an attempt of r and returns what reports its end, with the
// bytes of the answer read and the attempt's failure, bounded by
// PlacementError for a placement request and by AttemptError for any
// other. Every attempt of r after the first is a retry.
func (a AttemptObserver) Begin(ctx context.Context, r *objfile.Request, placement bool) func(bytes int64, err error) {
	o := objfile.ObserverFromContext(ctx)
	if o == nil {
		return func(int64, error) {}
	}

	end := o.Begin(*r)
	r.Retry = true
	return func(bytes int64, err error) {
		if end != nil {
			if placement {
				err = PlacementError(err, a.Provider)
			} else {
				err = AttemptError(err, a.Provider, a.Codes...)
			}
			end(objfile.RequestResult{Bytes: bytes, Err: err})
		}
	}
}
