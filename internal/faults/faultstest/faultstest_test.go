// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package faultstest

import (
	"bytes"
	"os"
	"os/exec"
	"path/filepath"
	"strconv"
	"testing"
)

func TestRunPattern(t *testing.T) {
	for _, c := range []struct{ name, parent, want string }{
		{"TestM/s3/spill=false", "", `^TestM$/^s3$/^spill=false$`},
		{"TestM/s3/spill=false", "^TestM$", `^TestM$/^s3$/^spill=false$`},
		// The parent's elements below the test select its arms.
		{"TestM/s3/spill=false", "TestM/s3/spill=false/rename#4", `^TestM$/^s3$/^spill=false$/rename#4`},
		{"TestM/a.b", "TestM/a.b/x/y", `^TestM$/^a\.b$/x/y`},
		// Split as the testing package splits: not at a '/' inside
		// parentheses or a class, or escaped; alternation below the top
		// level stays in its element.
		{"TestM/s3", `TestM/s3/(x|y)$`, `^TestM$/^s3$/(x|y)$`},
		{"TestM/s3", `TestM/(s3|gcs)/(a/b)`, `^TestM$/^s3$/(a/b)`},
		{"TestM/s3", `TestM/s3/[/]x/y`, `^TestM$/^s3$/[/]x/y`},
		{"TestM/s3", `TestM/s3/a\/b`, `^TestM$/^s3$/a\/b`},
		{"TestM/s3", `TestM/s3/]x/y`, `^TestM$/^s3$/]x/y`},
		// Top-level alternation: all of the test's arms.
		{"TestM/s3", "TestM|TestN/s3/x", `^TestM$/^s3$`},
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

// evidenceEnv names the directory where an isolated body records that it
// ran; the parent sets it, its children inherit it.
const evidenceEnv = "SWATH_TEST_ISOLATED_EVIDENCE"

// TestIsolated: each isolated test's body runs, in a child that runs it
// alone, never in the parent. Each body records the process it ran in; the
// parent requires a record from a process other than its own for each.
func TestIsolated(t *testing.T) {
	names := []string{"a", "b"}
	if !isChild {
		t.Setenv(evidenceEnv, t.TempDir())
	}
	dir := os.Getenv(evidenceEnv)
	t.Run("group", func(t *testing.T) {
		for _, name := range names {
			t.Run(name, func(t *testing.T) {
				Isolated(t, func(t *testing.T) {
					if marker != t.Name() {
						t.Fatalf("body of %s ran in a process for %q", t.Name(), marker)
					}
					if err := os.WriteFile(filepath.Join(dir, name), []byte(strconv.Itoa(os.Getpid())), 0o644); err != nil {
						t.Fatal(err)
					}
				})
			})
		}
	})
	if isChild {
		return
	}
	for _, name := range names {
		b, err := os.ReadFile(filepath.Join(dir, name))
		if err != nil {
			t.Fatalf("the body of group/%s never ran: %v", name, err)
		}
		if pid, _ := strconv.Atoi(string(b)); pid == os.Getpid() {
			t.Fatalf("the body of group/%s ran in the parent", name)
		}
	}
}

// TestIsolatedRefusesAnotherMarker: a process started for one test, or
// that inherited an empty marker, fails an isolated test it reaches for
// another (a nested Isolated reaches it the same way) instead of skipping
// it.
func TestIsolatedRefusesAnotherMarker(t *testing.T) {
	if isChild {
		t.Skip("runs the test binary itself")
	}
	for _, m := range []string{"", "TestIsolated/group/b"} {
		cmd := exec.Command(os.Args[0], "-test.run=^TestIsolated$/^group$/^a$", "-test.v", "-test.count=1")
		cmd.Env = append(os.Environ(), childEnv+"="+m, evidenceEnv+"="+t.TempDir())
		out, err := cmd.CombinedOutput()
		if err == nil || !bytes.Contains(out, []byte("--- FAIL: TestIsolated/group/a ")) || !bytes.Contains(out, []byte("was started for")) {
			t.Errorf("marker %q: %v, want TestIsolated/group/a to fail:\n%s", m, err, out)
		}
	}
}
