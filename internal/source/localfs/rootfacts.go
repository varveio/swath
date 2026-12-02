// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package localfs

import (
	"context"
	"os"

	"github.com/varveio/swath/internal/source"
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

// rootDirectory is the facts of the directory a held root lists (OpenHeld,
// or OpenDir without a prefix), read from the handle the caller holds and
// never by path: nil for a root opened by its path (New), a listing of a
// directory below the held one, and when no fact could be read.
func (p *Provider) rootDirectory() *source.RootDirectory {
	if p.heldFile == nil || p.prefix != "" {
		return nil
	}
	f, err := ReadRootFacts(context.Background(), p.heldFile)
	if err != nil || f.Device == nil && f.AllocatedBytes == nil {
		return nil
	}
	return &source.RootDirectory{Device: f.Device, AllocatedBytes: f.AllocatedBytes}
}
