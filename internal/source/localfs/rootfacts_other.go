// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !linux && !darwin && !windows

package localfs

func readRootFacts(uintptr) RootFacts { return RootFacts{} }
