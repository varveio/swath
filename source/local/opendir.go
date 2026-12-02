// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package local

import (
	"context"
	"os"

	"github.com/varveio/swath/internal/source/localfs"
)

// OpenDirectory opens an absolute directory path for enumeration. The
// caller closes the returned file. Each component is opened without
// following links, except for verified Windows volume mount points.
// Windows accepts drive-rooted and UNC share paths. Dot and dot-dot components are invalid.
//
// Use errors.Is with listing.ErrInvalidRequest for invalid paths,
// listing.ErrNotDirectory for files and refused links, and listing.ErrLink
// to distinguish refused links. On unsupported platforms the error matches
// listing.ErrUnsupported. Native open errors and context cancellation are
// preserved.
func OpenDirectory(ctx context.Context, absolutePath string) (*os.File, error) {
	return localfs.OpenAbsoluteDirectory(ctx, absolutePath, true)
}

// OpenSearchDirectory is like OpenDirectory but opens the final directory
// for traversal without requesting enumeration access.
func OpenSearchDirectory(ctx context.Context, absolutePath string) (*os.File, error) {
	return localfs.OpenAbsoluteDirectory(ctx, absolutePath, false)
}
