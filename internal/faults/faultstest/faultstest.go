// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package faultstest runs fault-injection tests side by side (test
// support; nothing in the tool imports it).
//
// The faults hook is process-wide: while a test has it set, every run in
// the process that reaches a crash point consults it, so two tests that
// inject faults cannot share a process. Isolated gives a test a process of
// its own: the parent marks the test parallel and runs the test binary
// again for that one test, whose body runs in the child with the hook to
// itself, exactly as it would run alone.
package faultstest

import (
	"bytes"
	"context"
	"flag"
	"fmt"
	"os"
	"os/exec"
	"regexp"
	"runtime"
	"strconv"
	"strings"
	"testing"
	"time"
)

// childEnv names, in a child, the one test it runs.
const childEnv = "SWATH_TEST_ISOLATED"

// marker is childEnv as this process started (isChild: set at all), read
// before any test can change the environment.
var marker, isChild = os.LookupEnv(childEnv)

// grace bounds the margins before the parent's timeout: the child's own
// timeout ends a margin before it, so the child's goroutine dump reaches
// the parent's report, and the parent kills a child still running half a
// margin before it.
const grace = 30 * time.Second

// Isolated runs body as t in a process of its own, parallel to t's other
// isolated siblings. In the parent it calls t.Parallel and passes t only
// when the child ran t to a pass; the child's output is t's log (all of it
// on a failure, under -v otherwise). In the child it runs body for t; the
// child's -run selects t alone, so Isolated reached there for another
// test (a nested use, or a marker the process inherited) fails.
//
// The child is given t's name as its -run pattern, followed by whatever
// the parent's -run names below t (so one arm of a matrix can still be
// selected; a parent pattern with alternation at its top level, which
// cannot be split by level, runs all of t's subtests), the parent's
// -skip, -short, -failfast, coverage directory and timeout, and its
// GOMAXPROCS (a -cpu setting included). Body may use t.Setenv and
// process-wide hooks: nothing else runs in its process. Go's -parallel
// limit bounds the children running at once.
func Isolated(t *testing.T, body func(t *testing.T)) {
	t.Helper()
	if isChild {
		if marker != t.Name() {
			t.Fatalf("isolated: this process was started for %q (%s), not %s: a nested Isolated, or %s inherited", marker, childEnv, t.Name(), childEnv)
		}
		body(t)
		return
	}
	t.Parallel()
	args := []string{"-test.run=" + runPattern(t.Name(), flagValue("test.run")), "-test.v", "-test.count=1",
		"-test.cpu=" + strconv.Itoa(runtime.GOMAXPROCS(0))}
	for _, f := range []string{"test.skip", "test.gocoverdir"} {
		if v := flagValue(f); v != "" {
			args = append(args, "-"+f+"="+v)
		}
	}
	for _, f := range []string{"test.short", "test.failfast"} {
		if flagValue(f) == "true" {
			args = append(args, "-"+f)
		}
	}
	ctx := context.Background()
	if d, ok := t.Deadline(); ok {
		margin := min(grace, time.Until(d)/2)
		args = append(args, "-test.timeout="+(time.Until(d)-margin).String())
		var cancel context.CancelFunc
		ctx, cancel = context.WithDeadline(ctx, d.Add(-margin/2))
		defer cancel()
	}
	cmd := exec.CommandContext(ctx, os.Args[0], args...)
	cmd.Env = append(os.Environ(), childEnv+"="+t.Name())
	cmd.WaitDelay = grace / 10 // a killed child's output pipe, if something else holds it
	start := time.Now()
	out, err := cmd.CombinedOutput()
	if ctx.Err() != nil {
		err = fmt.Errorf("killed at the parent's deadline: %w", err)
	}
	if err != nil || !passed(out, t.Name()) {
		t.Fatalf("isolated child %v (%v, %s): %s did not pass:\n%s", cmd.Args, err, time.Since(start).Round(time.Millisecond), t.Name(), out)
	}
	if testing.Verbose() {
		t.Logf("isolated child, %s:\n%s", time.Since(start).Round(time.Millisecond), out)
	}
}

// passed reports whether a child's -v output holds name's pass line: a
// child that skipped t, ran nothing or failed has none.
func passed(out []byte, name string) bool {
	for line := range bytes.Lines(out) {
		if bytes.HasPrefix(bytes.TrimLeft(line, " "), []byte("--- PASS: "+name+" (")) {
			return true
		}
	}
	return false
}

// runPattern is the child's -run for the test named name: each element of
// name, anchored, then the elements of the parent's pattern parent below
// name's depth. A parent pattern with alternation at its top level is not
// split: the child selects all of name's subtests, a superset of the
// parent's selection, never fewer tests than it asked for.
func runPattern(name, parent string) string {
	elems := strings.Split(name, "/")
	for i, e := range elems {
		elems[i] = "^" + regexp.QuoteMeta(e) + "$"
	}
	if below, ok := splitLevels(parent); ok && len(below) > len(elems) {
		elems = append(elems, below[len(elems):]...)
	}
	return strings.Join(elems, "/")
}

// splitLevels splits a -run pattern into its per-level elements as the
// testing package does: at each '/' outside a character class and
// parentheses, an escaped character skipped. ok is false for an empty
// pattern and for one with alternation at its top level, whose
// alternatives each have their own levels.
func splitLevels(s string) (elems []string, ok bool) {
	if s == "" {
		return nil, false
	}
	class, paren := 0, 0
	for i := 0; i < len(s); i++ {
		switch s[i] {
		case '[':
			class++
		case ']':
			class = max(class-1, 0) // an unmatched ']' is a literal
		case '(':
			if class == 0 {
				paren++
			}
		case ')':
			if class == 0 {
				paren--
			}
		case '\\':
			i++
		case '/', '|':
			if class != 0 || paren != 0 {
				break
			}
			if s[i] == '|' {
				return nil, false
			}
			elems, s, i = append(elems, s[:i]), s[i+1:], -1
		}
	}
	return append(elems, s), true
}

// flagValue is the value of the test flag name, empty when it is not
// registered.
func flagValue(name string) string {
	if f := flag.Lookup(name); f != nil {
		return f.Value.String()
	}
	return ""
}
