// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package command

import (
	"os"
	"syscall"
)

// oNoFollow makes an open of a symbolic link fail (ELOOP).
const oNoFollow = syscall.O_NOFOLLOW

func multipleLinks(_ *os.File, fi os.FileInfo) (bool, error) {
	st, ok := fi.Sys().(*syscall.Stat_t)
	return ok && st.Nlink > 1, nil
}

// oNonblock prevents a FIFO substituted before open from blocking.
const oNonblock = syscall.O_NONBLOCK
