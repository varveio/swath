// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"encoding/pem"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/spf13/pflag"

	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// TestS3EndpointFromProfile: without a flag or an endpoint variable, the
// endpoint_url of the profile in use is --endpoint-url, as the AWS CLI has
// it: its services section's before its own, from the credentials file as
// well (--s3-credentials-file's in place of the shared one), and not when the
// profile or the environment says to ignore it. The requests go there with
// the profile's key.
func TestS3EndpointFromProfile(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_CA_BUNDLE", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	var signed atomic.Value
	srv := s3test.Serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signed.Store(r.URL.Path + " " + r.Header.Get("Authorization"))
		w.Write([]byte(`<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>`))
	}))
	// Each place has a path of its own at the one server, so that a request
	// says which of them it went by.
	const keys = "aws_access_key_id = ID\naws_secret_access_key = secret\nregion = there\n"
	at := func(place string) string { return srv + "/" + place }
	dir := t.TempDir()
	tls := httptest.NewUnstartedServer(nil)
	tls.StartTLS()
	t.Cleanup(tls.Close)
	bundle := filepath.Join(dir, "ca.pem")
	if err := os.WriteFile(bundle, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tls.Certificate().Raw}), 0o600); err != nil {
		t.Fatal(err)
	}
	config, credentials, other := filepath.Join(dir, "config"), filepath.Join(dir, "credentials"), filepath.Join(dir, "other")
	for name, text := range map[string]string{
		other: "[file]\nendpoint_url = " + at("other") + "\n" + keys + "[default]\nendpoint_url = " + at("other") + "\n" + keys,
		config: "[profile own]\nendpoint_url = " + at("own") + "\n" + keys +
			"[profile service]\nservices = store\nendpoint_url = " + at("own") + "\n" + keys +
			"[services store]\ns3 =\n  endpoint_url = " + at("service") + "\n" +
			"[profile ignored]\nignore_configured_endpoint_urls = true\nendpoint_url = " + at("own") + "\n" + keys +
			"[profile bundle]\nca_bundle = " + filepath.Join(dir, "none.pem") + "\nendpoint_url = " + at("own") + "\n" + keys +
			"[profile split]\nregion = there\n" +
			"[profile none]\n" + keys,
		credentials: "[file]\nendpoint_url = " + at("file") + "\n" + keys + "[split]\nendpoint_url = " + at("file") + "\n" + keys,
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
		{"the profile's", nil, []string{"--s3-profile", "own"}, "own"},
		{"AWS_PROFILE's", map[string]string{"AWS_PROFILE": "own"}, nil, "own"},
		{"its services section's", nil, []string{"--s3-profile", "service"}, "service"},
		{"its services section's, a variable empty", map[string]string{"AWS_ENDPOINT_URL": "", "AWS_ENDPOINT_URL_S3": "unset"}, []string{"--s3-profile", "service"}, "service"},
		{"the credentials file's", nil, []string{"--s3-profile", "file"}, "file"},
		{"the credentials file's, the profile in both", nil, []string{"--s3-profile", "split"}, "file"},
		{"--s3-credentials-file's", nil, []string{"--s3-profile", "file", "--s3-credentials-file", other}, "other"},
		{"--s3-credentials-file's default profile", nil, []string{"--s3-credentials-file", other}, "other"},
		{"the flag wins", map[string]string{"AWS_ENDPOINT_URL": at("env")}, []string{"--s3-profile", "service", "--endpoint-url", at("flag")}, "flag"},
		{"the environment wins", map[string]string{"AWS_ENDPOINT_URL": at("env")}, []string{"--s3-profile", "service"}, "env"},
		{"its CA bundle not there, another given", nil, []string{"--s3-profile", "bundle", "--ca-bundle", bundle}, "own"},
		{"the profile ignores it", nil, []string{"--s3-profile", "ignored"}, ""},
		{"the profile ignores a variable too", map[string]string{"AWS_ENDPOINT_URL_S3": at("env")}, []string{"--s3-profile", "ignored"}, ""},
		{"the environment does not ignore it", map[string]string{"AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "false"}, []string{"--s3-profile", "ignored"}, "own"},
		{"the environment ignores it", map[string]string{"AWS_IGNORE_CONFIGURED_ENDPOINT_URLS": "true"}, []string{"--s3-profile", "own"}, ""},
		{"none", nil, []string{"--s3-profile", "none"}, ""},
	} {
		t.Run(c.name, func(t *testing.T) {
			for k, v := range c.env {
				t.Setenv(k, v)
				if v == "unset" {
					os.Unsetenv(k)
				}
			}
			o, err := openS3Args(t, nil, c.args...)
			if err != nil {
				t.Fatal(err)
			}
			id := o.Identity()
			want := ""
			if c.want != "" {
				want = at(c.want)
			}
			if got := identityField(id, "endpoint"); got != want {
				t.Fatalf("identity endpoint %q, want %q", got, want)
			}
			if got := identityField(id, "path style") == "true"; got != (c.want != "") {
				t.Fatalf("path style %v at endpoint %q", got, c.want)
			}
			if c.want == "" {
				return // Amazon's own: no request is sent
			}
			countOnce(t, o)
			if got, _ := signed.Load().(string); !strings.HasPrefix(got, "/"+c.want+"/bkt ") || !strings.Contains(got, "Credential=ID/") || !strings.Contains(got, "/there/s3/") {
				t.Fatalf("the request: %s", got)
			}
		})
	}

	if _, err := openS3Args(t, nil, "--s3-profile", "own", "--s3-fips"); !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), "the profile's endpoint_url") {
		t.Fatalf("--s3-fips at the profile's endpoint: %v", err)
	}
	if err := os.WriteFile(config, []byte("[profile twice]\nrole_arn = r\nsource_profile = gone\nendpoint_url = "+at("own")+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	// The profile an anonymous listing goes by is the environment's, and what
	// is wrong with its credentials does not matter.
	t.Setenv("AWS_PROFILE", "twice")
	if o, err := openS3Args(t, nil, "--anonymous"); err != nil || identityField(o.Identity(), "endpoint") != at("own") {
		t.Fatalf("anonymous, a configuration that does not load: %v", err)
	}
	fs := pflag.NewFlagSet("t", pflag.ContinueOnError)
	factory(t, "s3://bkt").RegisterFlags(fs, false)
	if err := fs.Parse([]string{"--anonymous"}); err != nil {
		t.Fatal(err)
	}
	const tenant = "s3://profiletenant:bkt"
	if AcceptTenant(fs, tenant); source.RedactRoot(tenant) != tenant {
		t.Fatalf("a tenant's bucket at that endpoint: %s", source.RedactRoot(tenant))
	}
	t.Setenv("AWS_PROFILE", "")
	if o, err := openS3Args(t, nil, "--s3-profile", "twice"); err == nil {
		t.Fatalf("a configuration that does not load listed %q", identityField(o.Identity(), "endpoint"))
	}
	if _, err := openS3Args(t, nil, "--s3-profile", "missing"); err == nil || !strings.Contains(err.Error(), "missing") {
		t.Fatalf("a profile that is not there: %v", err)
	}
}

// TestS3Aliases: a bucket given by a service's own scheme is its s3:// root,
// and any other root is as given.
func TestS3Aliases(t *testing.T) {
	for _, c := range []struct {
		root, want, scheme string
	}{
		{"t3://bkt/logs/", "s3://bkt/logs/", "t3"},
		{"T3://bkt", "s3://bkt", "t3"},
		{"tigris://bkt/A", "s3://bkt/A", "tigris"},
		{"b2://bkt/logs/", "s3://bkt/logs/", "b2"},
		{"R2://bkt", "s3://bkt", "r2"},
		{"s3://bkt/t3://x", "s3://bkt/t3://x", ""},
		{"t3", "t3", ""}, // a local directory
		{"b2", "b2", ""},
		{"t3/bkt", "t3/bkt", ""},
	} {
		if got := registry.Canonical(c.root); got != c.want {
			t.Errorf("Canonical(%q) = %q, want %q", c.root, got, c.want)
		}
		if _, scheme, ok := registry.Alias(c.root); scheme != c.scheme || ok != (scheme != "") {
			t.Errorf("Alias(%q) = %q, %v", c.root, scheme, ok)
		}
	}
}
