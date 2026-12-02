// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"os"
)

// RootFacts holds the facts available from an open directory handle.
type RootFacts struct {
	Device         *uint64 // same identifier as listing.Entry.Device
	AllocatedBytes *int64  // allocation of the directory itself
}

// ReadRootFacts borrows root's handle to read its available facts.
func ReadRootFacts(ctx context.Context, root *os.File) (RootFacts, error) {
	if err := ctx.Err(); err != nil {
		return RootFacts{}, err
	}

	var facts RootFacts
	if root != nil {
		if conn, err := root.SyscallConn(); err == nil {
			if err := conn.Control(func(fd uintptr) { facts = readRootFacts(fd) }); err != nil {
				facts = RootFacts{}
			}
		}
	}
	if err := ctx.Err(); err != nil {
		return RootFacts{}, err
	}
	return facts, nil
}
