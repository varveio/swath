// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package source

import "syscall"

// refusedErrno and noRouteErrnos are the connect errors Unreachable reads as
// deterministic.
var (
	refusedErrno  error = syscall.ECONNREFUSED
	noRouteErrnos       = []error{syscall.ENETUNREACH, syscall.EHOSTUNREACH}
)
