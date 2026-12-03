// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package command

import "syscall"

// oNoFollow makes an open of a symbolic link fail (ELOOP).
const oNoFollow = syscall.O_NOFOLLOW

// oNonblock prevents a FIFO substituted before open from blocking.
const oNonblock = syscall.O_NONBLOCK
