// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"errors"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"syscall"
	"testing"

	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/shellword"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/s3/s3test"
	readerlisting "github.com/varveio/swath/reader/listing"
	pubsource "github.com/varveio/swath/source"
)

// parseAlias parses args and completes an alias, as runWith does.
func parseAlias(cmd command, args ...string) (options, string, error) {
	o, root, err := parseList(args, io.Discard, cmd)
	if err == nil {
		err = o.resolveAlias(context.Background(), root)
	}
	return o, root, err
}

// openedAt opens root with o's flags and returns the identity's fields.
func openedAt(t *testing.T, o options, root string) map[string]string {
	t.Helper()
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
	return got
}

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
		{[]string{"t3://bkt", "--no-s3-path-style=false"}, []string{"list", "--no-s3-path-style=false", endpoint, "--s3-region=auto", "s3://bkt"}},
		{[]string{"s3://bkt"}, []string{"list", "s3://bkt"}},
	} {
		o, root, err := parseAlias(command{}, c.args...)
		if err != nil {
			t.Fatalf("%q: %v", c.args, err)
		}
		if !slices.Equal(o.argv, c.want) || root != c.want[len(c.want)-1] {
			t.Errorf("%q: root %q, recorded %q, want %q", c.args, root, o.argv, c.want)
		}
		again, _, err := parseAlias(command{}, o.argv[1:]...)
		if err != nil || !slices.Equal(again.argv, o.argv) {
			t.Errorf("%q replayed: %q, %v", o.argv, again.argv, err)
		}
	}

	// The flags are set, not only recorded: the source opens there.
	s3test.NoCredentials(t)
	o, root, err := parseAlias(command{}, "t3://bkt/logs/", "--anonymous")
	if err != nil {
		t.Fatal(err)
	}
	got := openedAt(t, o, root)
	if got["endpoint"] != "https://t3.storage.dev" || got["region"] != "auto" || got["path style"] != "false" {
		t.Errorf("the source opened as %v", got)
	}

	if _, _, err := parseAlias(command{}, "t3://bkt", "--endpoint-url", "https://store.example"); err == nil || !strings.Contains(err.Error(), "leave out --endpoint-url") {
		t.Fatalf("another endpoint: %v", err)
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

// TestStoreSchemes: b2://BUCKET and r2://BUCKET run as s3://BUCKET at the
// endpoint of the bucket's region or account, found from what was given
// before Backblaze is asked, and are recorded so: a parse of the record asks
// nothing, gives the record again and opens the same store, whatever the
// environment says then.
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
	// Each file has its profile's endpoint beside half a key pair, or alone.
	half, own := filepath.Join(t.TempDir(), "config"), filepath.Join(t.TempDir(), "credentials")
	for name, text := range map[string]string{half: "[default]\naws_access_key_id = ID\nendpoint_url = " + eu + "\n", own: "[default]\nendpoint_url = " + eu + "\n"} {
		if err := os.WriteFile(name, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}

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
		{"b2 contradictory endpoint and region", nil, []string{"b2://bkt", "--endpoint-url", west, "--s3-region", "us-east-005"}, nil, "conflicts with --endpoint-url region us-west-004", 0},
		{"b2 Amazon's region", nil, []string{"b2://bkt", "--s3-region", "us-east-1"}, nil, "not a Backblaze B2 region", 0},
		{"b2 another endpoint", nil, []string{"b2://bkt", "--endpoint-url", r2}, nil, "use s3://BUCKET with this", 0},
		{"b2 no bucket", nil, []string{"b2://"}, nil, "s3://bucket", 0},
		{"b2 an empty endpoint", map[string]string{"AWS_ENDPOINT_URL_S3": r2}, []string{"b2://bkt", "--endpoint-url="}, []string{"list", "--endpoint-url=", "--endpoint-url=" + east, "--s3-region=us-east-005", "s3://bkt"}, "", 1},
		{"b2 a flag of another provider", nil, []string{"b2://bkt", "--azure-fetch-tags"}, nil, "--azure-fetch-tags", 0},
		{"b2 a credential in the root", nil, []string{"b2://u:SECRET@bkt"}, nil, "[redacted]", 0},
		{"b2 anonymous", nil, []string{"b2://bkt", "--anonymous"}, nil, "give --s3-region", 0},
		{"b2 with a bearer token", nil, []string{"b2://bkt", "--s3-bearer-token-command", "echo t"}, nil, "give --s3-region", 0},
		{"b2 unverified TLS", nil, []string{"b2://bkt", "--no-verify-ssl"}, nil, "remove --no-verify-ssl", 0},
		{"b2 dualstack refused offline", nil, []string{"b2://bkt", "--s3-dualstack"}, nil, "--s3-dualstack", 0},
		{"t3 fips refused offline", nil, []string{"t3://bkt", "--s3-fips"}, nil, "--s3-fips", 0},
		{"r2 account", map[string]string{"CLOUDFLARE_ACCOUNT_ID": account}, []string{"r2://bkt/a"}, []string{"list", "--endpoint-url=" + r2, "--s3-region=auto", "s3://bkt/a"}, "", 0},
		{"r2 configured before the account", map[string]string{"CLOUDFLARE_ACCOUNT_ID": account, "AWS_ENDPOINT_URL": eu}, []string{"r2://bkt"}, []string{"list", "--endpoint-url=" + eu, "--s3-region=auto", "s3://bkt"}, "", 0},
		{"r2 endpoint", nil, []string{"r2://bkt", "--endpoint-url", eu}, []string{"list", "--endpoint-url=" + eu, "--s3-region=auto", "s3://bkt"}, "", 0},
		{"r2 anonymous, beside half a key pair", map[string]string{"AWS_CONFIG_FILE": half}, []string{"r2://bkt", "--anonymous"}, []string{"list", "--anonymous", "--endpoint-url=" + eu, "--s3-region=auto", "s3://bkt"}, "", 0},
		{"r2 with a bearer token, the credentials file's", map[string]string{"AWS_SHARED_CREDENTIALS_FILE": own}, []string{"r2://bkt", "--s3-bearer-token-command", "echo t"},
			[]string{"list", "--s3-bearer-token-command=[redacted]", "--endpoint-url=" + eu, "--s3-region=auto", "s3://bkt"}, "", 0},
		{"r2 no account", nil, []string{"r2://bkt"}, nil, "set CLOUDFLARE_ACCOUNT_ID", 0},
		{"r2 not an account", map[string]string{"CLOUDFLARE_ACCOUNT_ID": "evil.example/x"}, []string{"r2://bkt"}, nil, "32 hexadecimal digits", 0},
		{"r2 another endpoint", nil, []string{"r2://bkt", "--endpoint-url", east}, nil, "use s3://BUCKET with this", 0},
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
			o, _, err := parseAlias(command{}, c.args...)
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
			t.Setenv("AWS_ENDPOINT_URL_S3", "https://elsewhere.example")
			again, root, err := parseAlias(command{}, o.argv[1:]...)
			if err != nil || !slices.Equal(again.argv, o.argv) || asked != c.requests {
				t.Fatalf("replayed: %q, %v, asked %d times", again.argv, err, asked)
			}
			if got := openedAt(t, again, root)["endpoint"]; !slices.Contains(c.want, "--endpoint-url="+got) {
				t.Errorf("opened at %q", got)
			}
		})
	}
}

// TestStoreSchemesCredentialsFile: --s3-credentials-file is read as the
// shared credentials file is: Backblaze is asked with its key, and a B2 or
// R2 endpoint it sets is the configured one, so nothing is asked.
func TestStoreSchemesCredentialsFile(t *testing.T) {
	const (
		key  = "0050123456789abcdef012345"
		east = "https://s3.us-east-005.backblazeb2.com"
		west = "https://s3.us-west-004.backblazeb2.com"
		r2   = "https://0123456789abcdef0123456789abcdef.eu.r2.cloudflarestorage.com"
	)
	var asked []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, _, _ := r.BasicAuth()
		asked = append(asked, id)
		io.WriteString(w, `{"apiInfo":{"storageApi":{"s3ApiUrl":"`+east+`"}}}`)
	}))
	defer srv.Close()
	old := client.B2AuthorizeURL
	client.B2AuthorizeURL = srv.URL
	defer func() { client.B2AuthorizeURL = old }()

	s3test.NoCredentials(t)
	t.Setenv("CLOUDFLARE_ACCOUNT_ID", "")
	dir := t.TempDir()
	file := filepath.Join(dir, "credentials")
	if err := os.WriteFile(file, []byte("[default]\naws_access_key_id = "+key+"\naws_secret_access_key = SECRET\n"+
		"[b2]\nendpoint_url = "+west+"\naws_access_key_id = "+key+"\naws_secret_access_key = SECRET\n"+
		"[r2]\nendpoint_url = "+r2+"\naws_access_key_id = id\naws_secret_access_key = SECRET\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(dir, "config"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(dir, "none"))

	for _, c := range []struct {
		args, want []string
		asked      int
	}{
		{[]string{"b2://bkt", "--s3-credentials-file", file}, []string{"list", "--s3-credentials-file=" + file, "--endpoint-url=" + east, "--s3-region=us-east-005", "s3://bkt"}, 1},
		{[]string{"b2://bkt", "--s3-credentials-file", file, "--s3-profile", "b2"},
			[]string{"list", "--s3-credentials-file=" + file, "--s3-profile=b2", "--endpoint-url=" + west, "--s3-region=us-west-004", "s3://bkt"}, 0},
		{[]string{"r2://bkt", "--s3-credentials-file", file, "--s3-profile", "r2"},
			[]string{"list", "--s3-credentials-file=" + file, "--s3-profile=r2", "--endpoint-url=" + r2, "--s3-region=auto", "s3://bkt"}, 0},
	} {
		asked = nil
		o, _, err := parseAlias(command{}, c.args...)
		if err != nil || !slices.Equal(o.argv, c.want) {
			t.Errorf("%q: recorded %q, %v, want %q", c.args, o.argv, err, c.want)
		}
		if len(asked) != c.asked || c.asked > 0 && asked[0] != key {
			t.Errorf("%q: Backblaze was asked with %q, want %d times with the file's key", c.args, asked, c.asked)
		}
	}
}

// TestCredentialsFileUnreadable: an --s3-credentials-file that is not there, or
// is a directory, ends the command before any request and before the output is
// made. The environment's keys, which the SDK would go on to, sign nothing.
func TestCredentialsFileUnreadable(t *testing.T) {
	captureStderr(t)
	s3test.NoCredentials(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	var requests atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		w.WriteHeader(http.StatusForbidden)
	}))
	defer srv.Close()
	old := client.B2AuthorizeURL
	client.B2AuthorizeURL = srv.URL
	defer func() { client.B2AuthorizeURL = old }()
	dir := t.TempDir()
	for _, file := range []string{filepath.Join(dir, "none"), dir} {
		for _, source := range [][]string{{"s3://bkt", "--endpoint-url", srv.URL}, {"b2://bkt"}} {
			out := filepath.Join(t.TempDir(), "ds")
			args := append([]string{"list", "-o", out, "--s3-credentials-file", file}, source...)
			err := dispatch(context.Background(), args, &bytes.Buffer{})
			if exitCode(t, err) != exitUsage || !strings.Contains(err.Error(), "--s3-credentials-file") || !strings.Contains(err.Error(), file) {
				t.Errorf("%q: exit %d, %v, want a usage error naming the flag and the file", args, exitCode(t, err), err)
			}
			if _, err := os.Stat(out); !errors.Is(err, os.ErrNotExist) {
				t.Errorf("%q: the output is made (%v)", args, err)
			}
		}
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("%d requests sent", n)
	}
}

// TestAliasLookupRefused: a lookup that Backblaze refuses ends the command as
// a refused listing does, and its report keeps the alias, since s3://BUCKET
// without an endpoint would be another store's.
func TestAliasLookupRefused(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "0050123456789abcdef012345")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { w.WriteHeader(http.StatusUnauthorized) }))
	defer srv.Close()
	old := client.B2AuthorizeURL
	client.B2AuthorizeURL = srv.URL
	defer func() { client.B2AuthorizeURL = old }()

	report := filepath.Join(t.TempDir(), "report.json")
	err := runWith(context.Background(), command{}, []string{"b2://bkt", "--report", report}, io.Discard, nil, false, nil)
	var ee *exitError
	if !errors.As(err, &ee) || ee.out.Cause != string(objhttp.ClassAuth) {
		t.Fatalf("%+v", err)
	}
	b, err := os.ReadFile(report)
	if err != nil || !strings.Contains(string(b), `"b2://bkt"`) || strings.Contains(string(b), "s3://bkt") || strings.Contains(string(b), "SECRET") {
		t.Fatalf("%v, %s", err, b)
	}

	ctx, cancel := context.WithCancelCause(context.Background())
	cancel(&signalError{syscall.SIGTERM})
	err = runWith(ctx, command{}, []string{"b2://bkt"}, io.Discard, nil, false, nil)
	if !errors.As(err, &ee) || ee.code != exitTerminated || ee.out.Class != inventory.ClassTerminated || ee.out.StopSource != "sigterm" {
		t.Fatalf("stopped by a signal: %+v", err)
	}
}

// TestAliasLookupDeadline: --max-duration bounds the lookup too: one that
// Backblaze never answers stops at the deadline (exit 124), not at the
// lookup's own request timeouts.
func TestAliasLookupDeadline(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("AWS_ACCESS_KEY_ID", "0050123456789abcdef012345")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) { <-r.Context().Done() }))
	defer srv.Close()
	old := client.B2AuthorizeURL
	client.B2AuthorizeURL = srv.URL
	defer func() { client.B2AuthorizeURL = old }()

	err := runWith(context.Background(), command{}, []string{"b2://bkt", "--max-duration", "100ms", "--request-timeout", "1s"}, io.Discard, nil, false, nil)
	var ee *exitError
	if !errors.As(err, &ee) || ee.code != exitDeadline || ee.out.StopSource != "timebox" {
		t.Fatalf("%+v", err)
	}
}

// TestAliasAddressValidationParity: CLI alias parsing and source.ExpandAlias
// refuse the same malformed alias addresses without leaking credentials.
func TestAliasAddressValidationParity(t *testing.T) {
	const secret = "TOPSECRET"
	for _, tc := range []struct {
		name    string
		address string
	}{
		{"b2 missing bucket", "b2://"},
		{"r2 missing bucket", "r2://"},
		{"t3 missing bucket", "t3://"},
		{"b2 empty bucket with prefix", "b2:///prefix"},
		{"b2 userinfo in authority", "b2://u:" + secret + "@bkt/logs/"},
		{"t3 userinfo in authority", "t3://u:" + secret + "@bkt"},
		{"r2 query in authority", "r2://bkt?sig=" + secret},
		{"b2 fragment in authority", "b2://bkt#" + secret},
		{"b2 NUL in authority", "b2://bkt\x00" + secret},
		{"t3 NUL in authority", "t3://bkt\x00" + secret},
	} {
		t.Run(tc.name, func(t *testing.T) {
			_, libErr := pubsource.ExpandAlias(tc.address, nil)
			if !errors.Is(libErr, readerlisting.ErrInvalidRequest) {
				t.Fatalf("ExpandAlias(%q) err = %v, want ErrInvalidRequest", tc.address, libErr)
			}
			if strings.Contains(libErr.Error(), secret) {
				t.Errorf("ExpandAlias leaked secret: %v", libErr)
			}

			_, _, cliErr := parseAlias(command{}, tc.address)
			var u usageError
			if !errors.As(cliErr, &u) {
				t.Fatalf("parseAlias(%q) err = %v, want usageError", tc.address, cliErr)
			}
			if strings.Contains(cliErr.Error(), secret) {
				t.Errorf("parseAlias leaked secret: %v", cliErr)
			}
		})
	}
}
