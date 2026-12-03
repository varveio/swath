// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"errors"
	"strings"
	"testing"

	"github.com/spf13/pflag"
)

// TestSubcommandHelp: every command's --help prints usable help on stdout
// and is a help request (exit 0), not a usage error: diag, show, and
// resume with each accepted flag's description.
func TestSubcommandHelp(t *testing.T) {
	for _, c := range []struct {
		args []string
		want []string
	}{
		{[]string{"diag", "--help"}, []string{"swath diag list SOURCE", "swath diag count SOURCE"}},
		{[]string{"show", "--help"}, []string{"swath show DIR", "--journal"}},
		// What --max-prefixes counts: every depth's prefixes and the total.
		{[]string{"du", "--help"}, []string{"--max-prefixes N fail past N prefixes held, the total row included",
			"It counts the prefixes of every depth down to --depth and the total's own row: swath du -d 1 over two prefixes holds 3."}},
		{[]string{"resume", "--help"}, []string{"swath resume DIR", "-workers", "--s3-bearer-token-command", "-progress"}},
		{[]string{"list", "--help"}, []string{"SOURCE", "A name ending in .parquet is refused unless it ends in / (an explicit directory). A file's name says its format; a --format that agrees with it is accepted.", "-o logs-inventory", "swath list s3://bucket/logs/ -o logs-inventory", "swath list gs://bucket -o rows.jsonl.zst"}},
	} {
		var out bytes.Buffer
		err := dispatch(context.Background(), c.args, &out)
		if !errors.Is(err, pflag.ErrHelp) {
			t.Errorf("%v: err %v, want a help request", c.args, err)
		}
		var u usageError
		if errors.As(err, &u) {
			t.Errorf("%v: a usage error", c.args)
		}
		for _, w := range c.want {
			if !strings.Contains(strings.Join(strings.Fields(out.String()), " "), w) {
				t.Errorf("%v: help lacks %q:\n%s", c.args, w, out.String())
			}
		}
	}
}
