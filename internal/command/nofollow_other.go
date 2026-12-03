// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !unix

package command

// oNoFollow: no such open flag here; createNoFollow's Lstat refuses a link.
const oNoFollow = 0

// oNonblock prevents a FIFO substituted before open from blocking.
const oNonblock = 0
