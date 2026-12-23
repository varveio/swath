// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/s3/client"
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
		o, root, err := parseList(context.Background(), c.args, io.Discard, command{})
		if err != nil {
			t.Fatalf("%q: %v", c.args, err)
		}
		if !slices.Equal(o.argv, c.want) || root != c.want[len(c.want)-1] {
			t.Errorf("%q: root %q, recorded %q, want %q", c.args, root, o.argv, c.want)
		}
		again, _, err := parseList(context.Background(), o.argv[1:], io.Discard, command{})
		if err != nil || !slices.Equal(again.argv, o.argv) {
			t.Errorf("%q replayed: %q, %v", o.argv, again.argv, err)
		}
	}

	// The flags are set, not only recorded: the source opens there.
	s3test.NoCredentials(t)
	o, root, err := parseList(context.Background(), []string{"t3://bkt/logs/", "--anonymous"}, io.Discard, command{})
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

	if _, _, err := parseList(context.Background(), []string{"t3://bkt", "--endpoint-url", "https://store.example"}, io.Discard, command{}); err == nil || !strings.Contains(err.Error(), "with it, give s3://bkt") {
		t.Fatalf("another endpoint: %v", err)
	}
	if _, _, err := parseList(context.Background(), []string{"t3://user:SECRET@bkt/p", "--endpoint-url", "https://store.example"}, io.Discard, command{}); err == nil || strings.Contains(err.Error(), "SECRET") {
		t.Fatalf("another endpoint, a credential in the root: %v", err)
	}
	for word, want := range map[string]string{"t3://bkt/logs/": "swath list t3://bkt/logs/", "S3://bkt": "swath list s3://bkt", "s3://bkt/a'b": `swath list 's3://bkt/a'\''b'"`, "t3://u:SECRET@bkt": "swath list 't3://[redacted]'", "t3://bkt/my logs": "swath list 't3://bkt/my logs'"} {
		if got := suggestCommand(word); !strings.Contains(got, want) || strings.Contains(got, "SECRET") {
			t.Errorf("%s: %s, want %s", word, got, want)
		}
	}
}

// TestStoreSchemes: b2://BUCKET and r2://BUCKET run as s3://BUCKET at the
// endpoint of the bucket's region or account, found from what was given
// before Backblaze is asked, and are recorded so: a parse of the record asks
// nothing and gives the record again.
func TestStoreSchemes(t *testing.T) {
	const (
		account = "0123456789abcdef0123456789abcdef"
		east    = "https://s3.us-east-005.backblazeb2.com"
		west    = "https://s3.us-west-004.backblazeb2.com"
		r2      = "https://" + account + ".r2.cloudflarestorage.com"
		eu      = "https://" + account + ".eu.r2.cloudflarestorage.com"
	)
	asked := 0
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		asked++
		io.WriteString(w, `{"apiInfo":{"storageApi":{"s3ApiUrl":"`+east+`"}}}`)
	}))
	defer srv.Close()
	old := client.B2AuthorizeURL
	client.B2AuthorizeURL = srv.URL
	defer func() { client.B2AuthorizeURL = old }()

	for _, c := range []struct {
		name     string
		env      map[string]string
		args     []string
		want     []string // the record, or
		refusal  string   // the message of a refused command line
		requests int
	}{
		{"b2 asks", nil, []string{"b2://bkt/logs/"}, []string{"list", "--endpoint-url=" + east, "--s3-region=us-east-005", "s3://bkt/logs/"}, "", 1},
		{"b2 region", nil, []string{"b2://bkt", "--s3-region", "us-west-004"}, []string{"list", "--s3-region=us-west-004", "--endpoint-url=" + west, "s3://bkt"}, "", 0},
		{"b2 region before the environment", map[string]string{"AWS_ENDPOINT_URL_S3": east}, []string{"b2://bkt", "--s3-region", "us-west-004"},
			[]string{"list", "--s3-region=us-west-004", "--endpoint-url=" + west, "s3://bkt"}, "", 0},
		{"b2 environment", map[string]string{"AWS_ENDPOINT_URL_S3": west}, []string{"b2://bkt"}, []string{"list", "--endpoint-url=" + west, "--s3-region=us-west-004", "s3://bkt"}, "", 0},
		{"b2 another store's environment", map[string]string{"AWS_ENDPOINT_URL_S3": r2}, []string{"b2://bkt"}, []string{"list", "--endpoint-url=" + east, "--s3-region=us-east-005", "s3://bkt"}, "", 1},
		{"b2 endpoint", nil, []string{"b2://bkt", "--endpoint-url", west}, []string{"list", "--endpoint-url=" + west, "--s3-region=us-west-004", "s3://bkt"}, "", 0},
		{"b2 Amazon's region", nil, []string{"b2://bkt", "--s3-region", "us-east-1"}, nil, "not a Backblaze B2 region", 0},
		{"b2 another endpoint", nil, []string{"b2://bkt", "--endpoint-url", r2}, nil, "with it, give s3://bkt", 0},
		{"b2 no bucket", nil, []string{"b2://"}, nil, "s3://bucket", 0},
		{"b2 anonymous", nil, []string{"b2://bkt", "--anonymous"}, nil, "give --s3-region", 0},
		{"r2 account", map[string]string{"CLOUDFLARE_ACCOUNT_ID": account}, []string{"r2://bkt/a"}, []string{"list", "--endpoint-url=" + r2, "--s3-region=auto", "s3://bkt/a"}, "", 0},
		{"r2 configured before the account", map[string]string{"CLOUDFLARE_ACCOUNT_ID": account, "AWS_ENDPOINT_URL": eu}, []string{"r2://bkt"}, []string{"list", "--endpoint-url=" + eu, "--s3-region=auto", "s3://bkt"}, "", 0},
		{"r2 endpoint", nil, []string{"r2://bkt", "--endpoint-url", eu}, []string{"list", "--endpoint-url=" + eu, "--s3-region=auto", "s3://bkt"}, "", 0},
		{"r2 no account", nil, []string{"r2://bkt"}, nil, "set CLOUDFLARE_ACCOUNT_ID", 0},
		{"r2 not an account", map[string]string{"CLOUDFLARE_ACCOUNT_ID": "evil.example/x"}, []string{"r2://bkt"}, nil, "32 hexadecimal digits", 0},
		{"r2 another endpoint", nil, []string{"r2://u:SECRET@bkt", "--endpoint-url", east}, nil, "give s3://", 0},
	} {
		t.Run(c.name, func(t *testing.T) {
			s3test.NoCredentials(t)
			t.Setenv("CLOUDFLARE_ACCOUNT_ID", "")
			t.Setenv("AWS_ACCESS_KEY_ID", "0050123456789abcdef012345")
			t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")
			for k, v := range c.env {
				t.Setenv(k, v)
			}
			asked = 0
			o, _, err := parseList(context.Background(), c.args, io.Discard, command{})
			if asked != c.requests {
				t.Errorf("Backblaze was asked %d times, want %d", asked, c.requests)
			}
			if c.refusal != "" {
				if u := (usageError{}); !errors.As(err, &u) || !strings.Contains(err.Error(), c.refusal) || strings.Contains(err.Error(), "SECRET") {
					t.Errorf("refused with %v, want %q", err, c.refusal)
				}
				return
			}
			if err != nil || !slices.Equal(o.argv, c.want) {
				t.Fatalf("recorded %q, %v, want %q", o.argv, err, c.want)
			}
			again, _, err := parseList(context.Background(), o.argv[1:], io.Discard, command{})
			if err != nil || !slices.Equal(again.argv, o.argv) || asked != c.requests {
				t.Errorf("replayed: %q, %v, asked %d times", again.argv, err, asked)
			}
		})
	}
}
