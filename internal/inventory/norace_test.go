// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !race

package inventory

// raceHeapBytes: no race detector, nothing added (race_test.go).
const raceHeapBytes = 0
