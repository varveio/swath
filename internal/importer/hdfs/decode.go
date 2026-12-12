// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"context"
	"sync"
	"time"

	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/internal/importer/hdfs/fsimage"
)

// The decode modes of a section (Decode.Mode) and the reasons for them.
const (
	ModeSerial      = "serial"      // one goroutine reads the section
	ModeSubsections = "subsections" // a worker per INODE_SUB or INODE_DIR_SUB window
	ModeFrames      = "frames"      // records framed serially, batches decoded by the workers

	ReasonOneWorker     = "one_worker"     // Options.Workers is 1
	ReasonSmall         = "small_section"  // below tuning.serialBytes
	ReasonSubsections   = "subsections"    // the image indexes the section (HDFS-14617)
	ReasonCompressed    = "compressed"     // Hadoop writes no sub-sections into a compressed image
	ReasonNoSubsections = "no_subsections" // an uncompressed image saved without them
)

// Decode is how one section was decoded.
type Decode struct {
	Mode    string `json:"mode"`
	Reason  string `json:"reason"`
	Units   int    `json:"units"` // windows or frame batches decoded
	Records int64  `json:"records"`
	Ms      int64  `json:"ms"`
}

// tuning holds the decode and walk constants; tests shrink them.
type tuning struct {
	serialBytes int64 // a section shorter than this is read serially
	frameBytes  int   // the byte budget of a frame batch
	chunk       int   // rows per directory chunk the reader emits
}

var defaults = tuning{serialBytes: 1 << 20, frameBytes: 4 << 20, chunk: 2048}

// plan chooses how to decode section sec, given its usable windows.
func plan(sec fsimage.Section, windows []fsimage.Section, workers int, compressed bool, t tuning) Decode {
	switch {
	case workers <= 1:
		return Decode{Mode: ModeSerial, Reason: ReasonOneWorker}
	case len(windows) > 1:
		return Decode{Mode: ModeSubsections, Reason: ReasonSubsections}
	case sec.Length < t.serialBytes:
		return Decode{Mode: ModeSerial, Reason: ReasonSmall}
	case compressed:
		return Decode{Mode: ModeFrames, Reason: ReasonCompressed}
	}
	return Decode{Mode: ModeFrames, Reason: ReasonNoSubsections}
}

// unit is one piece of a section a worker decodes: a window, or a batch of
// framed records.
type unit struct {
	window fsimage.Section
	frames *fsimage.Frames
}

// decodeSection decodes sec by d.Mode on up to workers goroutines. dec
// turns one unit into a chunk; the chunks come back in file order, so every
// mode yields the same sequence. It stops at the first error.
func decodeSection[C any](ctx context.Context, im *fsimage.Image, sec fsimage.Section, windows []fsimage.Section,
	workers int, t tuning, d *Decode, dec func(context.Context, unit) (C, error),
) ([]C, error) {
	start := time.Now()
	defer func() { d.Ms = time.Since(start).Milliseconds() }()
	switch d.Mode {
	case ModeSerial:
		d.Units = 1
		c, err := dec(ctx, unit{window: sec})
		return []C{c}, err
	case ModeSubsections:
		d.Units = len(windows)
		out := make([]C, len(windows))
		g, ctx := errgroup.WithContext(ctx)
		g.SetLimit(workers)
		for i, w := range windows {
			g.Go(func() (err error) {
				out[i], err = dec(ctx, unit{window: w})
				return err
			})
		}
		return out, g.Wait()
	}
	var (
		mu  sync.Mutex
		out []C
	)
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(workers + 1) // the framer and the workers
	g.Go(func() error {
		seq := 0
		return im.Frames(ctx, sec, t.frameBytes, func(f *fsimage.Frames) error {
			i := seq
			seq++
			mu.Lock()
			var zero C
			out = append(out, zero)
			d.Units++
			mu.Unlock()
			// Blocks while every worker is busy: at most workers batches
			// are framed ahead of the decoding.
			g.Go(func() error {
				c, err := dec(ctx, unit{frames: f})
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
