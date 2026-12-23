// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// TestConfiguredEndpointFiles: the profile's endpoint is found in either file,
// the credentials file's first, also where the SDK, which merges them, drops
// it. Files the SDK cannot load are refused, and so is an endpoint that
// cannot be read.
func TestConfiguredEndpointFiles(t *testing.T) {
	const services = "[services store]\ns3 =\n  endpoint_url = https://service\n"
	for _, c := range []struct {
		name, config, credentials, profile string
		want                               string
		refused                            bool
	}{
		{name: "none"},
		{name: "default", config: "[default]\nendpoint_url = https://own\n", want: "https://own"},
		{name: "a named profile", config: "[default]\nendpoint_url = https://default\n[profile a]\nendpoint_url = https://own\n", profile: "a", want: "https://own"},
		{name: "a profile that is not there", config: "[default]\nendpoint_url = https://own\n", profile: "a"},
		{name: "services", config: "[default]\nservices = store\nendpoint_url = https://own\n" + services, want: "https://service"},
		{name: "the credentials file's", config: "[default]\nregion = r\n", credentials: "[default]\nendpoint_url = https://own\n", want: "https://own"},
		{name: "both files", config: "[default]\nendpoint_url = https://config\n", credentials: "[default]\nendpoint_url = https://own\n", want: "https://own"},
		{name: "services before the credentials file's own", config: "[default]\nservices = store\n" + services, credentials: "[default]\nendpoint_url = https://own\n", want: "https://service"},
		{name: "ignored in the credentials file", config: "[default]\nendpoint_url = https://own\n", credentials: "[default]\nignore_configured_endpoint_urls = true\n"},
		{name: "a role whose keys the other file has", config: "[profile a]\nrole_arn = arn:aws:iam::1:role/r\nsource_profile = keys\nendpoint_url = https://own\n",
			credentials: "[keys]\naws_access_key_id = ID\naws_secret_access_key = SECRET\n", profile: "a", want: "https://own"},
		{name: "a role in the credentials file", config: "[profile keys]\naws_access_key_id = ID\naws_secret_access_key = SECRET\n[profile a]\nendpoint_url = https://own\n", credentials: "[a]\nrole_arn = arn:aws:iam::1:role/r\nsource_profile = keys\n", profile: "a", want: "https://own"},
		{name: "that role with an endpoint", config: "[profile keys]\naws_access_key_id = ID\naws_secret_access_key = SECRET\n", credentials: "[a]\nrole_arn = arn:aws:iam::1:role/r\nsource_profile = keys\nendpoint_url = https://own\n", profile: "a", want: "https://own"},
		{name: "that role with an endpoint, in both files", config: "[profile keys]\naws_access_key_id = ID\naws_secret_access_key = SECRET\n[profile a]\nregion = r\n", credentials: "[a]\nrole_arn = arn:aws:iam::1:role/r\nsource_profile = keys\nendpoint_url = https://own\n", profile: "a", refused: true},
		{name: "that role with none, beside a profile with one", config: "[profile keys]\naws_access_key_id = ID\naws_secret_access_key = SECRET\n[profile a]\nendpoint_url = https://own\n", credentials: "[a]\nrole_arn = arn:aws:iam::1:role/services/r # endpoint_url\nsource_profile = keys\n[b]\nendpoint_url = https://b\n", profile: "a", want: "https://own"},
		{name: "that role with one in capitals", config: "[profile keys]\naws_access_key_id = ID\naws_secret_access_key = SECRET\n[profile a]\nendpoint_url = https://own\n", credentials: "[a]\nrole_arn = arn:aws:iam::1:role/services/r # endpoint_url\nsource_profile = keys\nENDPOINT_URL: https://other\n", profile: "a", refused: true},
		{name: "services in the other file", config: "[profile a]\nregion = r\n" + services, credentials: "[a]\nservices = store\n", profile: "a", refused: true},
		{name: "services in the other file, the profile in one", config: services, credentials: "[a]\nservices = store\n", profile: "a", want: "https://service"},
		{name: "half a key pair", config: "[default]\naws_access_key_id = ID\nendpoint_url = https://SECRET\n", refused: true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s3test.NoCredentials(t)
			dir := t.TempDir()
			for variable, f := range map[string][2]string{"AWS_CONFIG_FILE": {"config", c.config}, "AWS_SHARED_CREDENTIALS_FILE": {"credentials", c.credentials}} {
				name := filepath.Join(dir, f[0])
				if err := os.WriteFile(name, []byte(f[1]), 0o600); err != nil {
					t.Fatal(err)
				}
				t.Setenv(variable, name)
			}
			got, _, err := ConfiguredEndpoint(t.Context(), c.profile)
			if c.refused {
				if ce := (*objhttp.CredentialError)(nil); !errors.As(err, &ce) || strings.Contains(err.Error(), "SECRET") {
					t.Fatalf("%q, %v", got, err)
				}
				return
			}
			if err != nil || got != c.want {
				t.Fatalf("%q, %v, want %q", got, err, c.want)
			}
		})
	}
}

// TestSDKConfig: a client of the SDK's own gets New's rules: half a key
// pair in the environment is refused, and the bucket's region is not the
// token service's.
func TestSDKConfig(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	var signed string
	sts := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		signed = r.Header.Get("Authorization")
		w.WriteHeader(http.StatusForbidden)
	}))
	defer sts.Close()
	conf := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(conf, []byte("[profile role]\nregion = us-west-2\nrole_arn = arn:aws:iam::1:role/r\nsource_profile = keys\n"+
		"[profile keys]\naws_access_key_id = ID\naws_secret_access_key = secret\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", conf)
	t.Setenv("AWS_ENDPOINT_URL_STS", sts.URL)
	cfg, err := SDKConfig(t.Context(), Config{Endpoint: "https://store.example", Region: "auto", Profile: "role"})
	if err != nil || cfg.Region != "auto" {
		t.Fatalf("region %q, %v", cfg.Region, err)
	}
	if _, err := cfg.Credentials.Retrieve(context.Background()); err == nil || !strings.Contains(signed, "/us-west-2/sts/") {
		t.Fatalf("the role's request %q, %v", signed, err)
	}
	t.Setenv("AWS_ACCESS_KEY_ID", "ID")
	if _, err := SDKConfig(t.Context(), Config{}); err == nil || !strings.Contains(err.Error(), "without AWS_SECRET_ACCESS_KEY") {
		t.Fatalf("half a pair: %v", err)
	}
	for _, endpoint := range []string{"", source.TigrisEndpoint} {
		cfg, err := SDKConfig(t.Context(), Config{Endpoint: endpoint, Anonymous: true})
		if err != nil || !aws.IsCredentialsProvider(cfg.Credentials, aws.AnonymousCredentials{}) {
			t.Fatalf("anonymous at %q, half a pair: %T, %v", endpoint, cfg.Credentials, err)
		}
	}
}
