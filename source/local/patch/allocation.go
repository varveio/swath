// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package patch

// DirectoryAllocation is the identity and space on disk of one captured directory.
type DirectoryAllocation struct {
	Device, Inode uint64
	Bytes         int64
}

// AncestorAllocation returns the measured facts of an ancestor retained by AddAncestor.
func (c *Capture) AncestorAllocation(key string) (DirectoryAllocation, bool) {
	entry, ok := c.ancestors[key]
	if !ok {
		return DirectoryAllocation{}, false
	}
	return DirectoryAllocation{Device: uint64(entry.Dev), Inode: uint64(entry.Inode), Bytes: entry.Blocks}, true
}
