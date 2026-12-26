// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package porttest provides local TCP addresses that refuse connections
// (test support; nothing in the tool imports it).
//
// A port taken by listening on it and closing the listener is free again:
// any other test's server may be given it, and a test that expects a refused
// connection is then answered by a stranger. The ports here stay in use, by
// something that does not listen, until the test ends.
package porttest

import (
	"net"
	"testing"
	"time"

	"github.com/varveio/swath/internal/source"
)

// Refused is an address that refuses every connection until t ends.
func Refused(t testing.TB) string {
	t.Helper()
	c := connect(t)
	addr := c.LocalAddr().String()
	mustRefuse(t, addr)
	return addr
}

// connect opens a loopback connection, closed when t ends. Nothing listens
// on its local port, which stays in use while it is open: every system
// refuses a second connection to it.
func connect(t testing.TB) *net.TCPConn {
	t.Helper()
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { ln.Close() })
	c, err := net.Dial("tcp", ln.Addr().String())
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { c.Close() })
	return c.(*net.TCPConn)
}

// mustRefuse fails t unless addr refuses a connection. The bound is for a
// system that drops it instead: Windows takes about 2 s to refuse one.
func mustRefuse(t testing.TB, addr string) {
	t.Helper()
	c, err := net.DialTimeout("tcp", addr, 30*time.Second)
	if err == nil {
		c.Close()
		t.Fatalf("%s accepted a connection, want a refusal", addr)
	}
	if !source.Unreachable(err) {
		t.Fatalf("%s does not refuse connections on this system: %v", addr, err)
	}
}
