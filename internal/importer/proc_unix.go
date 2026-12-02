// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build unix

package importer

import (
	"os/exec"
	"syscall"
)

// procGroup starts cmd in a process group of its own and, when its
// context ends, kills the whole group: duckdb's threads and any process it
// started go with it.
func procGroup(cmd *exec.Cmd) {
	cmd.SysProcAttr = &syscall.SysProcAttr{Setpgid: true}
	cmd.Cancel = func() error { return syscall.Kill(-cmd.Process.Pid, syscall.SIGKILL) }
}
