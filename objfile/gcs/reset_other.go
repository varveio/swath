// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package gcs

// connReset reports platform-specific Windows reset errors; POSIX errnos are
// matched directly in retryable.
func connReset(error) bool { return false }
