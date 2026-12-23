// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package sorted

import "unsafe"

// Arena holds the bytes of a batch's strings: a row's strings view it, so
// a batch is a few allocations, and stays valid while any row of it does.
type Arena struct{ buf []byte }

const arenaChunk = 256 << 10

// Str copies b into the arena and returns a string viewing the copy.
func (a *Arena) Str(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	if cap(a.buf)-len(a.buf) < len(b) {
		a.buf = make([]byte, 0, max(arenaChunk, len(b)))
	}
	at := len(a.buf)
	a.buf = append(a.buf, b...)
	return unsafe.String(&a.buf[at], len(b))
}

// Copy is s copied into the arena: a string that no longer holds what s viewed.
func (a *Arena) Copy(s string) string {
	return a.Str(unsafe.Slice(unsafe.StringData(s), len(s)))
}
