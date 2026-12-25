// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package porttest

import (
	"fmt"
	"net"
	"os"
	"syscall"
)

// socket is the bound socket.
type socket = syscall.Handle

// bind reserves port (0: one of the system's choice); reuse, though its
// listener's last connections are still closing.
func bind(port int, reuse bool) (*Port, error) {
	var d syscall.WSAData
	if err := syscall.WSAStartup(uint32(0x202), &d); err != nil {
		return nil, os.NewSyscallError("wsastartup", err)
	}
	s, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, syscall.IPPROTO_TCP)
	if err != nil {
		return nil, os.NewSyscallError("socket", err)
	}
	p := &Port{sock: s}
	if reuse {
		if err := syscall.SetsockoptInt(s, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
			p.Close()
			return nil, os.NewSyscallError("setsockopt", err)
		}
	}
	if err := syscall.Bind(s, &syscall.SockaddrInet4{Port: port, Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		p.Close()
		return nil, os.NewSyscallError("bind", err)
	}
	sa, err := syscall.Getsockname(s)
	if err != nil {
		p.Close()
		return nil, os.NewSyscallError("getsockname", err)
	}
	p.Addr = fmt.Sprintf("127.0.0.1:%d", sa.(*syscall.SockaddrInet4).Port)
	return p, nil
}

// Close frees the port.
func (p *Port) Close() { _ = syscall.Closesocket(p.sock) }

// Listen listens on the reserved port. Package net makes no listener of an
// existing socket on Windows, so the port is released just before.
func (p *Port) Listen() (net.Listener, error) {
	p.Close()
	p.sock = syscall.InvalidHandle
	return net.Listen("tcp", p.Addr)
}
