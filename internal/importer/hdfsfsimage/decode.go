// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"cmp"
	"context"

	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
)

// tuning holds the decode and walk constants; tests shrink them.
type tuning struct {
	frameBytes int // the byte budget of a frame batch
	chunk      int // rows per directory chunk the reader emits
}

var defaults = tuning{frameBytes: 4 << 20, chunk: 2048}

// decodeSection frames section name (fsimage.Image.Frames) in batches of
// about frameBytes and decodes them with dec on up to workers goroutines
// beside the framer. The chunks come back in file order. It stops at the
// first error.
func decodeSection[C any](ctx context.Context, im *fsimage.Image, name string, workers, frameBytes int, dec func(*fsimage.Frames) (C, error)) ([]*C, error) {
	var out []*C
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(workers)
	ferr := im.Frames(gctx, name, frameBytes, func(f *fsimage.Frames) error {
		c := new(C)
		out = append(out, c)
		// Blocks while every worker is busy: one batch at most is framed
		// ahead of those being decoded.
		g.Go(func() (err error) {
			*c, err = dec(f)
			return err
		})
		return gctx.Err()
	})
	if err := cmp.Or(g.Wait(), ferr); err != nil {
		return nil, err
	}
	return out, nil
}
