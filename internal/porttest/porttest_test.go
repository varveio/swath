// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package porttest

import (
	"net"
	"testing"
)

// TestReserve: a reserved port refuses connections (Reserve checks it), and
// Listen then serves on it.
func TestReserve(t *testing.T) {
	p := Reserve(t)
	ln, err := p.Listen()
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	c, err := net.Dial("tcp", p.Addr)
	if err != nil {
		t.Fatalf("dial after Listen: %v", err)
	}
	c.Close()
}
