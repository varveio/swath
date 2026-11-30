// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package parquetout

import (
	"context"
	"os"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/schema"
)

// WriteFile writes rows, in strictly ascending key order, to f as one part
// of schema s, as a router's encoder writes each of its parts: the same
// recipe, footer stamps and this build's created_by. It then seals the
// part, syncing and closing f; f is closed when it fails too. The returned
// part's Path is f's name. ctx is checked before each page.
func WriteFile[P any](ctx context.Context, f *os.File, s *schema.Schema[P], rows []schema.Row[P]) (dataset.Part, error) {
	c := newCodec(1)
	defer c.Close()

	w, err := create(partFile{f}, s, c, func() int { return 1 }, "") // closes f when it fails
	if err != nil {
		return dataset.Part{}, err
	}
	for start := 0; start < len(rows); start += pageRows {
		if err := ctx.Err(); err != nil {
			w.abort()
			return dataset.Part{}, err
		}
		if err := w.write(rows[start:min(start+pageRows, len(rows))]); err != nil {
			w.abort()
			return dataset.Part{}, err
		}
	}

	return w.close()
}
