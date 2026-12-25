// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package porttest

import (
	"net"
	"testing"

	"github.com/varveio/swath/internal/source"
)

// TestReserve: a reserved port refuses connections as a wrong address does
// and cannot be bound by anyone else; Listen then serves on it.
func TestReserve(t *testing.T) {
	p := Reserve(t)
	c, err := net.Dial("tcp", p.Addr)
	if err == nil {
		c.Close()
		t.Fatal("a reserved port accepted a connection")
	}
	if !source.Unreachable(err) {
		t.Fatalf("dial: %v, want a refusal", err)
	}
	if ln, err := net.Listen("tcp", p.Addr); err == nil {
		ln.Close()
		t.Fatal("a reserved port was bound again")
	}
	ln, err := p.Listen()
	if err != nil {
		t.Fatal(err)
	}
	defer ln.Close()
	c, err = net.Dial("tcp", p.Addr)
	if err != nil {
		t.Fatalf("dial after Listen: %v", err)
	}
	c.Close()
}

// TestRetake: a port taken back from its listener refuses connections, one
// of the listener's still open.
func TestRetake(t *testing.T) {
	ln, err := net.Listen("tcp", "127.0.0.1:0")
	if err != nil {
		t.Fatal(err)
	}
	addr := ln.Addr().String()
	open, err := net.Dial("tcp", addr)
	if err != nil {
		t.Fatal(err)
	}
	defer open.Close()
	served, err := ln.Accept()
	if err != nil {
		t.Fatal(err)
	}
	defer served.Close()
	ln.Close()
	p, err := Retake(addr)
	if err != nil {
		t.Fatal(err)
	}
	defer p.Close()
	if c, err := net.Dial("tcp", addr); !source.Unreachable(err) {
		if err == nil {
			c.Close()
		}
		t.Fatalf("dial: %v, want a refusal", err)
	}
}
