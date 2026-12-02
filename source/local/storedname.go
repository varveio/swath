// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package local

import (
	"context"
	"os"

	"github.com/varveio/swath/internal/source/localfs"
)

// StoredName reads, from its handle, the basename the directory of an
// opened file or directory stores for it, byte for byte: on Windows, a
// file opened as foo.txt that is stored as Foo.txt is Foo.txt. A hard
// link's is the name of the link the handle was opened by. The name is
// never taken from entry.Name(). The caller keeps entry open and owns its
// lifetime.
//
// A volume root, which has no name, and every system other than Windows,
// which has no such read from a handle alone, are listing.ErrUnsupported.
// A failed read returns the native error, unless ctx is canceled before
// StoredName returns: cancellation always returns the context's error.
func StoredName(ctx context.Context, entry *os.File) (string, error) {
	return localfs.StoredName(ctx, entry)
}
