// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build race

package inventory

// raceHeapBytes is what the race detector adds to a listing's peak live
// heap (TestCountOnlyHoldsNothing): 400,000 keys over 32 workers peak at
// 21 to 28 MiB above the baseline without it and 34 to 42 MiB with it,
// on linux/arm64.
const raceHeapBytes = 16 << 20
