// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"io"
	"slices"
	"strings"
	"testing"
)

// TestTigrisSource: t3://BUCKET runs as s3://BUCKET at Tigris's endpoint and
// is recorded so, each flag it stands for in full, which a resume then
// replays (a parse of the record gives the record again). A region or an
// addressing flag given is kept; another endpoint is refused.
func TestTigrisSource(t *testing.T) {
	const endpoint = "--endpoint-url=https://t3.storage.dev"
	for _, c := range []struct{ args, want []string }{
		{[]string{"t3://bkt/logs/"}, []string{"list", endpoint, "--s3-region=auto", "--no-s3-path-style", "s3://bkt/logs/"}},
		{[]string{"--s3-region", "iad", "tigris://bkt"}, []string{"list", "--s3-region=iad", endpoint, "--no-s3-path-style", "s3://bkt"}},
		{[]string{"t3://bkt", "--s3-path-style"}, []string{"list", "--s3-path-style", endpoint, "--s3-region=auto", "s3://bkt"}},
		{[]string{"s3://bkt"}, []string{"list", "s3://bkt"}},
	} {
		o, root, err := parseList(c.args, io.Discard, command{})
		if err != nil {
			t.Fatalf("%q: %v", c.args, err)
		}
		if !slices.Equal(o.argv, c.want) || root != c.want[len(c.want)-1] {
			t.Errorf("%q: root %q, recorded %q, want %q", c.args, root, o.argv, c.want)
		}
		again, _, err := parseList(o.argv[1:], io.Discard, command{})
		if err != nil || !slices.Equal(again.argv, o.argv) {
			t.Errorf("%q replayed: %q, %v", o.argv, again.argv, err)
		}
	}
	if _, _, err := parseList([]string{"t3://bkt", "--endpoint-url", "https://store.example"}, io.Discard, command{}); err == nil || !strings.Contains(err.Error(), "with --endpoint-url, give s3://bkt") {
		t.Fatalf("another endpoint: %v", err)
	}
}
