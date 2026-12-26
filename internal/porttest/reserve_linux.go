// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package porttest

import (
	"fmt"
	"net"
	"os"
	"syscall"
	"testing"
)

// Port is an address that refuses connections until Listen: a socket bound
// to it, and not listening.
type Port struct {
	Addr string // 127.0.0.1:PORT
	sock *os.File
}

// Reserve reserves a port of the system's choice until t ends.
func Reserve(t testing.TB) *Port {
	t.Helper()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM|syscall.SOCK_CLOEXEC, 0)
	if err != nil {
		t.Fatal(os.NewSyscallError("socket", err))
	}
	p := &Port{sock: os.NewFile(uintptr(fd), "reserved port")}
	t.Cleanup(func() { p.sock.Close() })
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		t.Fatal(os.NewSyscallError("bind", err))
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		t.Fatal(os.NewSyscallError("getsockname", err))
	}
	p.Addr = fmt.Sprintf("127.0.0.1:%d", sa.(*syscall.SockaddrInet4).Port)
	mustRefuse(t, p.Addr)
	return p
}

// Listen starts listening on the reserved socket itself: the port is never
// free in between.
func (p *Port) Listen() (net.Listener, error) {
	if err := syscall.Listen(int(p.sock.Fd()), syscall.SOMAXCONN); err != nil {
		return nil, os.NewSyscallError("listen", err)
	}
	return net.FileListener(p.sock)
}
