// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package reader

import (
	"os"
	"syscall"
)

// openFlags open a file read-only and without blocking, so that opening a
// FIFO put in a file's place does not wait for a writer.
const openFlags = os.O_RDONLY | syscall.O_NONBLOCK
