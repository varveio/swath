// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package porttest

import (
	"fmt"
	"net"
	"os"
	"syscall"
)

// socket is the bound socket.
type socket = *os.File

// bind reserves port (0: one of the system's choice); reuse, though its
// listener's last connections are still closing.
func bind(port int, reuse bool) (*Port, error) {
	syscall.ForkLock.RLock()
	fd, err := syscall.Socket(syscall.AF_INET, syscall.SOCK_STREAM, 0)
	if err == nil {
		syscall.CloseOnExec(fd)
	}
	syscall.ForkLock.RUnlock()
	if err != nil {
		return nil, os.NewSyscallError("socket", err)
	}
	p := &Port{sock: os.NewFile(uintptr(fd), "reserved port")}
	if reuse {
		if err := syscall.SetsockoptInt(fd, syscall.SOL_SOCKET, syscall.SO_REUSEADDR, 1); err != nil {
			p.Close()
			return nil, os.NewSyscallError("setsockopt", err)
		}
	}
	if err := syscall.Bind(fd, &syscall.SockaddrInet4{Port: port, Addr: [4]byte{127, 0, 0, 1}}); err != nil {
		p.Close()
		return nil, os.NewSyscallError("bind", err)
	}
	sa, err := syscall.Getsockname(fd)
	if err != nil {
		p.Close()
		return nil, os.NewSyscallError("getsockname", err)
	}
	p.Addr = fmt.Sprintf("127.0.0.1:%d", sa.(*syscall.SockaddrInet4).Port)
	return p, nil
}

// Close frees the port.
func (p *Port) Close() { _ = p.sock.Close() }

// Listen starts listening on the reserved socket itself: the port is never
// free in between.
func (p *Port) Listen() (net.Listener, error) {
	if err := syscall.Listen(int(p.sock.Fd()), syscall.SOMAXCONN); err != nil {
		return nil, os.NewSyscallError("listen", err)
	}
	return net.FileListener(p.sock)
}
