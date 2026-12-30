// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import "golang.org/x/sys/windows"

// refusedErrno and noRouteErrnos are the connect errors Unreachable reads as
// deterministic: Winsock's codes, which syscall.ECONNREFUSED and its
// siblings (invented values on Windows) do not match.
var (
	refusedErrno  error = windows.WSAECONNREFUSED
	noRouteErrnos       = []error{windows.WSAENETUNREACH, windows.WSAEHOSTUNREACH}
)
