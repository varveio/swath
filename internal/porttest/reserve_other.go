// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !linux

package porttest

import (
	"net"
	"testing"
)

// Port is an address that refuses connections until Listen: an open
// connection's own. A bound socket that does not listen, as on Linux, is no
// substitute: macOS may drop a connection to it instead of refusing it.
type Port struct {
	Addr string // 127.0.0.1:PORT
	conn *net.TCPConn
}

// Reserve reserves a port of the system's choice until t ends.
func Reserve(t testing.TB) *Port {
	t.Helper()
	c := connect(t)
	p := &Port{Addr: c.LocalAddr().String(), conn: c}
	mustRefuse(t, p.Addr)
	return p
}

// Listen listens on the reserved port. The port is free from the close to
// the listen that follows it: should another process or test be given it
// there, Listen fails with the address in use. The connection is reset, not
// closed in order, so that it does not hold the port in TIME_WAIT.
func (p *Port) Listen() (net.Listener, error) {
	if err := p.conn.SetLinger(0); err != nil {
		return nil, err
	}
	if err := p.conn.Close(); err != nil {
		return nil, err
	}
	return net.Listen("tcp", p.Addr)
}
