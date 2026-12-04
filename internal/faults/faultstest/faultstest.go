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
	"flag"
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

// grace is how long before the parent's timeout a child's own ends, so the
// child's goroutine dump reaches the parent's report.
const grace = 30 * time.Second

// Isolated runs body as t in a process of its own, parallel to t's other
// isolated siblings. In the parent it calls t.Parallel and passes t only
// when the child ran t to a pass; the child's output is t's log (all of it
// on a failure, under -v otherwise). In the child it runs body for t and
// skips every other isolated test, so the child's -run selects t alone.
//
// The child is given t's name as its -run pattern, followed by whatever
// the parent's -run names below t (so one arm of a matrix can still be
// selected), the parent's -skip, -short and timeout, and its GOMAXPROCS
// (a -cpu setting included). Body may use t.Setenv and process-wide
// hooks: nothing else runs in its process. Go's -parallel limit bounds the
// children running at once.
func Isolated(t *testing.T, body func(t *testing.T)) {
	t.Helper()
	if name, ok := os.LookupEnv(childEnv); ok {
		if name != t.Name() {
			t.Skipf("isolated: this process runs %s only", name)
		}
		body(t)
		return
	}
	t.Parallel()
	args := []string{"-test.run=" + runPattern(t.Name(), flagValue("test.run")), "-test.v", "-test.count=1",
		"-test.cpu=" + strconv.Itoa(runtime.GOMAXPROCS(0))}
	if skip := flagValue("test.skip"); skip != "" {
		args = append(args, "-test.skip="+skip)
	}
	if testing.Short() {
		args = append(args, "-test.short")
	}
	if d, ok := t.Deadline(); ok {
		left := time.Until(d)
		args = append(args, "-test.timeout="+(left-min(grace, left/2)).String())
	}
	cmd := exec.Command(os.Args[0], args...)
	cmd.Env = append(os.Environ(), childEnv+"="+t.Name())
	start := time.Now()
	out, err := cmd.CombinedOutput()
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
// name's depth. Only a plain parent pattern is split ('/' between
// elements, no alternation, grouping, class or escape); any other selects
// all of name's subtests, a superset of the parent's selection, never
// fewer tests than it asked for.
func runPattern(name, parent string) string {
	elems := strings.Split(name, "/")
	for i, e := range elems {
		elems[i] = "^" + regexp.QuoteMeta(e) + "$"
	}
	if parent != "" && !strings.ContainsAny(parent, `|()[]\`) {
		if below := strings.Split(parent, "/"); len(below) > len(elems) {
			elems = append(elems, below[len(elems):]...)
		}
	}
	return strings.Join(elems, "/")
}

// flagValue is the value of the test flag name, empty when it is not
// registered.
func flagValue(name string) string {
	if f := flag.Lookup(name); f != nil {
		return f.Value.String()
	}
	return ""
}
