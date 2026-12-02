// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !unix

package importer

import "os/exec"

// procGroup leaves cmd as exec starts it: its context's end kills the
// process (exec.CommandContext).
func procGroup(*exec.Cmd) {}
