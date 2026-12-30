// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"testing"
	"time"

	"github.com/spf13/pflag"
)

// TestDurationFlag: a duration flag reads units.ParseTimeout's syntax and
// refuses a duration of nothing, which would be read as no limit. Only a flag
// whose help says what 0 does takes it, bare.
func TestDurationFlag(t *testing.T) {
	var d time.Duration
	for _, v := range []pflag.Value{Duration(&d), DurationOrOff(&d)} {
		for in, want := range map[string]time.Duration{"2d": 48 * time.Hour, "1h 30m": 90 * time.Minute, "42 s": 42 * time.Second, "500ms": 500 * time.Millisecond} {
			if err := v.Set(in); err != nil || d != want {
				t.Errorf("%s: %v %v", in, d, err)
			}
		}
		for _, bad := range []string{"", "-1h", "+1h", "0s", "0ms", "0.4ns", "00", "7", ".5h", "1.h", " 1h", "1h "} {
			if d = 7; v.Set(bad) == nil || d != 7 {
				t.Errorf("%q accepted: %v", bad, d)
			}
		}
	}
	if d = 7; Duration(&d).Set("0") == nil {
		t.Error("0 accepted where the help gives it no meaning")
	}
	if err := DurationOrOff(&d).Set("0"); err != nil || d != 0 {
		t.Errorf("0: %v %v", d, err)
	}
}

// TestSizeFlag: a size flag reads units.ParseSize's syntax, whole bytes, and
// refuses a size below the least it takes: 0 where there is no 0.
func TestSizeFlag(t *testing.T) {
	var n int64
	for in, want := range map[string]int64{"4MiB": 4 << 20, "4mb": 4e6, "123": 123, "64 MiB": 64 << 20, "1.1K": 1126} {
		if err := Size(&n, 1).Set(in); err != nil || n != want {
			t.Errorf("%s: %d, %v", in, n, err)
		}
	}
	for _, bad := range []string{"0", "0KiB", "0.1", "x", "-1", "8EiB", " 64MiB", "64MiB ", ".5G", "5.G", "1\u212a", "9223372036854775807.5"} {
		if n = 7; Size(&n, 1).Set(bad) == nil || n != 7 {
			t.Errorf("%q accepted: %d", bad, n)
		}
	}
	if err := Size(&n, 0).Set("0"); err != nil || n != 0 {
		t.Errorf("0 where it is a size: %d, %v", n, err)
	}
}
