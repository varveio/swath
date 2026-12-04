// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package faultstest

import (
	"os"
	"testing"
)

func TestRunPattern(t *testing.T) {
	for _, c := range []struct{ name, parent, want string }{
		{"TestM/s3/spill=false", "", `^TestM$/^s3$/^spill=false$`},
		{"TestM/s3/spill=false", "^TestM$", `^TestM$/^s3$/^spill=false$`},
		// The parent's elements below the test select its arms.
		{"TestM/s3/spill=false", "TestM/s3/spill=false/rename#4", `^TestM$/^s3$/^spill=false$/rename#4`},
		{"TestM/a.b", "TestM/a.b/x/y", `^TestM$/^a\.b$/x/y`},
		// Any other pattern: all of the test's arms.
		{"TestM/s3", "TestM|TestN/s3/x", `^TestM$/^s3$`},
		{"TestM/s3", `TestM/s3/(x|y)`, `^TestM$/^s3$`},
		{"TestM/s3", `TestM/s3/a\/b`, `^TestM$/^s3$`},
	} {
		if got := runPattern(c.name, c.parent); got != c.want {
			t.Errorf("runPattern(%q, %q) = %q, want %q", c.name, c.parent, got, c.want)
		}
	}
}

func TestPassed(t *testing.T) {
	out := []byte("=== RUN   TestM/a\n    --- SKIP: TestM/ab (0.00s)\n    --- FAIL: TestM/b (0.00s)\n    --- PASS: TestM/a (1.20s)\n")
	for name, want := range map[string]bool{"TestM/a": true, "TestM/ab": false, "TestM/b": false, "TestM": false} {
		if got := passed(out, name); got != want {
			t.Errorf("passed(%q) = %v, want %v", name, got, want)
		}
	}
}

// TestIsolated: each isolated test's body runs in a child that runs it
// alone, never in the parent.
func TestIsolated(t *testing.T) {
	for _, name := range []string{"a", "b"} {
		t.Run(name, func(t *testing.T) {
			Isolated(t, func(t *testing.T) {
				if got := os.Getenv(childEnv); got != t.Name() {
					t.Fatalf("body of %s ran in a process for %q", t.Name(), got)
				}
			})
		})
	}
}
