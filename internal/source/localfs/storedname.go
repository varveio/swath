// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"fmt"
	"os"

	"github.com/varveio/swath/reader/listing"
)

// StoredName borrows entry's handle to read the basename its directory
// stores for it.
func StoredName(ctx context.Context, entry *os.File) (string, error) {
	if err := ctx.Err(); err != nil {
		return "", err
	}
	if entry == nil {
		return "", fmt.Errorf("%w: no entry", listing.ErrInvalidRequest)
	}

	var name string
	conn, err := entry.SyscallConn()
	if err == nil {
		if cerr := conn.Control(func(fd uintptr) { name, err = handleStoredName(fd) }); cerr != nil {
			err = cerr
		}
	}
	// Cancellation wins over the read's own result, as in ReadRootFacts.
	if cerr := ctx.Err(); cerr != nil {
		return "", cerr
	}
	if err != nil {
		return "", err
	}
	return name, nil
}
