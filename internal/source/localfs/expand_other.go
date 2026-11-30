// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !linux && !windows

package localfs

import (
	"context"

	"github.com/varveio/swath/internal/source"
)

func (p *Provider) expandNative(ctx context.Context, r Range, e source.Emitter[Range, Entry], st *Stats) error {
	return p.expandPortable(ctx, r, e, st)
}
