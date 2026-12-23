// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"context"
	"io"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/shellword"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/s3/s3test"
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

	// The flags are set, not only recorded: the source opens there.
	s3test.NoCredentials(t)
	o, root, err := parseList([]string{"t3://bkt/logs/", "--anonymous"}, io.Discard, command{})
	if err != nil {
		t.Fatal(err)
	}
	pf, err := registry.Lookup(root)
	if err != nil {
		t.Fatal(err)
	}
	src, err := pf.Open(context.Background(), registry.Request{Root: root, Options: o.sources[pf.Scheme], Workers: 1})
	if err != nil {
		t.Fatal(err)
	}
	got := map[string]string{}
	for _, f := range src.(source.Identified).Identity().Fields {
		got[f.Name] = f.Value
	}
	if got["endpoint"] != "https://t3.storage.dev" || got["region"] != "auto" || got["path style"] != "false" {
		t.Errorf("the source opened as %v", got)
	}

	if _, _, err := parseList([]string{"t3://bkt", "--endpoint-url", "https://store.example"}, io.Discard, command{}); err == nil || !strings.Contains(err.Error(), "use s3://bkt") {
		t.Fatalf("another endpoint: %v", err)
	}
	if _, _, err := parseList([]string{"t3://user:SECRET@bkt/p", "--endpoint-url", "https://store.example"}, io.Discard, command{}); err == nil || strings.Contains(err.Error(), "SECRET") {
		t.Fatalf("another endpoint, a credential in the root: %v", err)
	}
	for word, operand := range map[string]string{
		"t3://bkt/logs/":    "t3://bkt/logs/",
		"S3://bkt":          "s3://bkt",
		"s3://bkt/a'b":      "s3://bkt/a'b",
		"t3://u:SECRET@bkt": "t3://[redacted]",
		"t3://bkt/my logs":  "t3://bkt/my logs",
	} {
		if got, want := suggestCommand(word), "swath list "+shellword.Quote(operand); !strings.Contains(got, want) || strings.Contains(got, "SECRET") {
			t.Errorf("%s: %s, want %s", word, got, want)
		}
	}
}
