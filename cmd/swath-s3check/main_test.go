// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"strings"
	"testing"
)

// TestRunArgs: the command line goes through run, as main gives it: -h is
// usage and 0, a flag that does not exist is usage and 2, and what a run
// prints goes to stdout, a failure to stderr.
func TestRunArgs(t *testing.T) {
	for _, c := range []struct {
		args         []string
		code         int
		stdout, errs string
	}{
		{[]string{"-h"}, 0, "", "usage: swath-s3check"},
		{[]string{"-no-such-flag"}, 2, "", "usage: swath-s3check"},
		{[]string{"-list"}, 0, "key-charset", ""},
		{[]string{"-run", "no-such-check"}, 2, "", `swath-s3check: no check "no-such-check"`},
	} {
		var stdout, stderr bytes.Buffer
		code := run(c.args, &stdout, &stderr)
		if code != c.code || !strings.Contains(stdout.String(), c.stdout) || !strings.Contains(stderr.String(), c.errs) ||
			c.stdout == "" && stdout.Len() > 0 || c.errs == "" && stderr.Len() > 0 {
			t.Errorf("%v: exit %d, stdout %q, stderr %q", c.args, code, stdout.String(), stderr.String())
		}
	}
}
