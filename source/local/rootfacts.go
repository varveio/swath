// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package local

import (
	"context"
	"os"

	"github.com/varveio/swath/internal/source/localfs"
)

// RootFacts holds independently optional facts about an opened directory.
type RootFacts = localfs.RootFacts

// ReadRootFacts reads facts about the opened directory itself. Unavailable
// facts have nil fields, including on unsupported systems. Cancellation
// returns the context error. The caller keeps root open and owns its lifetime.
func ReadRootFacts(ctx context.Context, root *os.File) (RootFacts, error) {
	return localfs.ReadRootFacts(ctx, root)
}
