// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"testing"
	"time"
)

// TestDurationFlag: a duration flag reads units.ParseDuration's syntax
// and refuses a negative duration.
func TestDurationFlag(t *testing.T) {
	var d time.Duration
	if err := Duration(&d).Set("2d"); err != nil || d != 48*time.Hour {
		t.Errorf("--max-duration 2d: %v %v", d, err)
	}
	if err := Duration(&d).Set("-1h"); err == nil {
		t.Error("a negative duration accepted")
	}
}

// TestSizeFlag: a size flag reads units.ParseSize's syntax, whole bytes, and
// refuses a size below the least it takes: 0 where there is no 0.
func TestSizeFlag(t *testing.T) {
	var n int64
	for in, want := range map[string]int64{"4MiB": 4 << 20, "4mb": 4e6, "123": 123, " 64 MiB ": 64 << 20, "1.1K": 1126} {
		if err := Size(&n, 1).Set(in); err != nil || n != want {
			t.Errorf("%s: %d, %v", in, n, err)
		}
	}
	for _, bad := range []string{"0", "0KiB", "0.1", "x", "-1", "8EiB"} {
		if n = 7; Size(&n, 1).Set(bad) == nil || n != 7 {
			t.Errorf("%q accepted: %d", bad, n)
		}
	}
	if err := Size(&n, 0).Set("0"); err != nil || n != 0 {
		t.Errorf("0 where it is a size: %d, %v", n, err)
	}
}
