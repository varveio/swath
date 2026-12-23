// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"errors"
	"net/http"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// TestS3EndpointFromProfile: without a flag or an endpoint variable, the
// endpoint_url of the profile in use is --endpoint-url, as the AWS CLI has
// it: its services section's before its own, from the credentials file as
// well, and not when the profile or the environment says to ignore it. The
// requests go there with the profile's key.
func TestS3EndpointFromProfile(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	var signed atomic.Value
	srv := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signed.Store(r.URL.Path + " " + r.Header.Get("Authorization"))
		w.Write([]byte(`<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`))
	}))
	const elsewhere, keys = "http://127.0.0.1:1", "aws_access_key_id = ID\naws_secret_access_key = secret\nregion = there\n"
	dir := t.TempDir()
	config, credentials := filepath.Join(dir, "config"), filepath.Join(dir, "credentials")
	for name, text := range map[string]string{
		config: "[profile own]\nendpoint_url = " + srv + "\n" + keys +
			"[profile service]\nservices = store\nendpoint_url = " + elsewhere + "\n" + keys +
			"[services store]\ns3 =\n  endpoint_url = " + srv + "\n" +
			"[profile ignored]\nignore_configured_endpoint_urls = true\nendpoint_url = " + elsewhere + "\n" + keys +
			"[profile none]\n" + keys,
		credentials: "[file]\nendpoint_url = " + srv + "\n" + keys,
	} {
		if err := os.WriteFile(name, []byte(text), 0o600); err != nil {
			t.Fatal(err)
		}
	}
	t.Setenv("AWS_CONFIG_FILE", config)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", credentials)

	for _, c := range []struct {
		name string
		env  map[string]string
		args []string
		want string
	}{
		{"the profile's", nil, []string{"--s3-profile", "own"}, srv},
		{"AWS_PROFILE's", map[string]string{"AWS_PROFILE": "own"}, nil, srv},
		{"its services section's", nil, []string{"--s3-profile", "service"}, srv},
		{"the credentials file's", nil, []string{"--s3-profile", "file"}, srv},
		{"the flag wins", nil, []string{"--s3-profile", "service", "--endpoint-url", srv}, srv},
		{"the environment wins", map[string]string{"AWS_ENDPOINT_URL": srv}, []string{"--s3-profile", "service"}, srv},
		{"the profile ignores it", nil, []string{"--s3-profile", "ignored"}, ""},
		{"the environment ignores it", map[string]string{"AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true"}, []string{"--s3-profile", "own"}, ""},
		{"none", nil, []string{"--s3-profile", "none"}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			for k, v := range c.env {
				t.Setenv(k, v)
			}
			o, err := openS3Args(t, nil, c.args...)
			if err != nil {
				t.Fatal(err)
			}
			id := o.Identity()
			if got := identityField(id, "endpoint"); got != c.want {
				t.Fatalf("identity endpoint %q, want %q", got, c.want)
			}
			if got := identityField(id, "path style") == "true"; got != (c.want != "") {
				t.Fatalf("path style %v at endpoint %q", got, c.want)
			}
			if c.want == "" {
				return // Amazon's own: no request is sent
			}
			countOnce(t, o)
			if got, _ := signed.Load().(string); !strings.HasPrefix(got, "/bkt ") || !strings.Contains(got, "Credential=ID/") || !strings.Contains(got, "/there/s3/") {
				t.Fatalf("the request: %s", got)
			}
		})
	}

	if _, err := openS3Args(t, nil, "--s3-profile", "own", "--s3-fips"); !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), "the profile's endpoint_url") {
		t.Fatalf("--s3-fips at the profile's endpoint: %v", err)
	}
	if _, err := openS3Args(t, nil, "--s3-profile", "missing"); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("a profile that is not there: %v", err)
	}
}

// TestTigrisShorthand: t3://BUCKET, as Tigris's own command line writes it
// (or tigris://), is the bucket's s3:// root, and stands for the flags that
// reach it; any other scheme stands for none.
func TestTigrisShorthand(t *testing.T) {
	for _, c := range []struct {
		root, want string
		short      bool
	}{
		{"t3://bkt/logs/", "s3://bkt/logs/", true},
		{"T3://bkt", "s3://bkt", true},
		{"tigris://bkt/A", "s3://bkt/A", true},
		{"s3://bkt/t3://x", "s3://bkt/t3://x", false},
		{"r2://bkt", "r2://bkt", false},
		{"t3/bkt", "t3/bkt", false},
	} {
		if got := registry.Canonical(c.root); got != c.want {
			t.Errorf("Canonical(%q) = %q, want %q", c.root, got, c.want)
		}
		flags := registry.Shorthand(c.root)
		if (len(flags) > 0) != c.short || c.short && flags[0] != (registry.FlagValue{Name: "endpoint-url", Value: "https://t3.storage.dev"}) {
			t.Errorf("Shorthand(%q) = %v", c.root, flags)
		}
	}
}
