// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"context"
	"sync"

	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
)

// tuning holds the decode and walk constants; tests shrink them.
type tuning struct {
	frameBytes int // the byte budget of a frame batch
	chunk      int // rows per directory chunk the reader emits
}

var defaults = tuning{frameBytes: 4 << 20, chunk: 2048}

// decodeSection frames section name (fsimage.Image.Frames) and decodes the
// batches with dec on up to workers goroutines beside the framer. The
// chunks come back in file order. It stops at the first error.
func decodeSection[C any](ctx context.Context, im *fsimage.Image, name string, workers int, t tuning, dec func(*fsimage.Frames) (C, error)) ([]C, error) {
	var (
		mu  sync.Mutex
		out []C
	)
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(workers + 1) // the framer and the workers
	g.Go(func() error {
		return im.Frames(ctx, name, t.frameBytes, func(f *fsimage.Frames) error {
			mu.Lock()
			i := len(out)
			out = append(out, *new(C))
			mu.Unlock()
			// Blocks while every worker is busy: at most workers batches
			// are framed ahead of the decoding.
			g.Go(func() error {
				c, err := dec(f)
				mu.Lock()
				out[i] = c
				mu.Unlock()
				return err
			})
			return ctx.Err()
		})
	})
	err := g.Wait()
	return out, err
}
