// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package porttest reserves a local TCP port that refuses connections (test
// support; nothing in the tool imports it).
//
// A port taken by listening on it and closing the listener is free again:
// any other test's server may be given it, and a test that expects a refused
// connection is then answered by a stranger. A Port stays bound without
// listening: a connection to it is refused, and no one else can bind it.
package porttest

import (
	"net/netip"
	"testing"
)

// Port is a reserved local address.
type Port struct {
	Addr string // 127.0.0.1:PORT
	sock socket
}

// Reserve reserves a port of the system's choice until t ends.
func Reserve(t testing.TB) *Port {
	t.Helper()
	p, err := bind(0, false)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(p.Close)
	return p
}

// Retake reserves addr, a listener's until just now: closing it leaves the
// port free no longer than this call takes. The caller closes it.
func Retake(addr string) (*Port, error) {
	a, err := netip.ParseAddrPort(addr)
	if err != nil {
		return nil, err
	}
	return bind(int(a.Port()), true)
}

// Refused is the address of a port reserved until t ends.
func Refused(t testing.TB) string {
	t.Helper()
	return Reserve(t).Addr
}
