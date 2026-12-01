// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcs

import (
	"errors"
	"syscall"
)

// connReset reports a connection the peer reset or aborted on Windows, where
// the error is surfaced as WSAECONNRESET or WSAECONNABORTED.
func connReset(err error) bool {
	return errors.Is(err, syscall.WSAECONNRESET) || errors.Is(err, syscall.WSAECONNABORTED)
}
