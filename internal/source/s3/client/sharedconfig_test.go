// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"cmp"
	"context"
	"errors"
	"math/rand/v2"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/smithy-go/logging"

	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

// TestConfiguredEndpointFiles: the profile's endpoint is found wherever the
// two files put it, also where the SDK, which merges them, drops it: in the
// credentials file beside a profile of the config file's, whatever that
// file's credential settings need of the other one. A header without its ]
// is refused, as its settings would go to the profile before.
func TestConfiguredEndpointFiles(t *testing.T) {
	const services = "[services store]\ns3 =\n  endpoint_url = https://service\n  other = x\ndynamodb =\n  endpoint_url = https://dynamo\n"
	for _, c := range []struct {
		name, config, credentials, profile string
		want                               string
		refused                            string
	}{
		{name: "none"},
		{name: "default", config: "[default]\nendpoint_url = https://own\n", want: "https://own"},
		{name: "default by its long name", config: "[default]\nendpoint_url = https://bare\n[profile default]\nendpoint_url = https://own\n", want: "https://own"},
		{name: "a bare name in the config file", config: "[a]\nendpoint_url = https://own\n", profile: "a"},
		{name: "form", config: "# c\r\n  [ profile\ta ] ; c\r\nEndpoint_URL: \"https://own\" # c\r\n", profile: "a", want: "https://own"},
		{name: "a value's own #", config: "[default]\nendpoint_url=https://own/#x\n", want: "https://own/#x"},
		{name: "a repeated section", config: "[default]\nendpoint_url = https://a\n[profile b]\n[default]\nendpoint_url = https://own\n", want: "https://own"},
		{name: "another service's", config: "[default]\ns3 =\n  endpoint_url = https://nested\n"},
		{name: "services", config: "[default]\nservices = store\nendpoint_url = https://own\n" + services, want: "https://service"},
		{name: "services of the credentials file's profile", config: "[default]\nregion = r\n" + services,
			credentials: "[default]\nservices = store\nendpoint_url = https://own\n", want: "https://service"},
		{name: "a session only the config file has", config: "[default]\nregion = r\n[sso-session work]\nsso_region = r\n",
			credentials: "[default]\nsso_session = work\nsso_account_id = 1\nsso_role_name = r\nendpoint_url = https://own\n", want: "https://own"},
		{name: "both files", config: "[default]\nendpoint_url = https://config\n", credentials: "[default]\nendpoint_url = https://own\n", want: "https://own"},
		{name: "ignored in the credentials file", config: "[default]\nendpoint_url = https://own\n", credentials: "[default]\nignore_configured_endpoint_urls = True\n"},
		{name: "a command's text in another profile", config: "[default]\nendpoint_url = https://own\n[profile a]\ncredential_process = sh -c '\n  [ -r f ] && exec cmd\n  '\n", want: "https://own"},
		{name: "services in both files", config: "[default]\nservices = store\nendpoint_url = https://own\n[services store]\ndynamodb =\n  endpoint_url = https://dynamo\n",
			credentials: "[services store]\ns3 =\n  endpoint_url = https://other\n", want: "https://own"},
		{name: "an indented header not closed", config: "[default]\nregion = r\n  [profile a\nendpoint_url = https://SECRET\n", refused: "config:3: a section header without its closing ]"},
		{name: "a header not closed", config: "[default]\nregion = r\n\n[profile a\nendpoint_url = https://SECRET\n", refused: "config:4: a section header without its closing ]"},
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
			got, _, err := ConfiguredEndpoint(c.profile)
			if c.refused != "" {
				if ce := (*objhttp.CredentialError)(nil); !errors.As(err, &ce) || !strings.Contains(err.Error(), c.refused) || strings.Contains(err.Error(), "SECRET") {
					t.Fatalf("%q, %v, want %q", got, err, c.refused)
				}
				return
			}
			if err != nil || got != c.want {
				t.Fatalf("%q, %v, want %q", got, err, c.want)
			}
		})
	}

	s3test.NoCredentials(t)
	t.Setenv("AWS_CONFIG_FILE", t.TempDir()) // a directory
	if _, _, err := ConfiguredEndpoint(""); err == nil || !strings.Contains(err.Error(), "AWS_CONFIG_FILE") {
		t.Fatalf("a file that cannot be read: %v", err)
	}
}

// TestParseSharedAsSDK: on files of every form of line, in any order, the
// endpoint found is the one the SDK's own parser gives.
func TestParseSharedAsSDK(t *testing.T) {
	s3test.NoCredentials(t)
	lines := []string{"[default]", "[profile default]", " [ profile\tdefault ] ; c", "\u00a0[profile other]", "[services store]", "[default] # c", "[]", "[Default]",
		"services = store", "SERVICES: store", "s3 =", "s3=", "s3 = x", "S3:", "s3.endpoint_url = https://dotted", "dynamodb =",
		"endpoint_url = https://a", "endpoint_url = \"https://b\" ; c", "endpoint_url=https://c;d", "endpoint_url =", "endpoint_url",
		"  endpoint_url = https://d", "  endpoint_url = \" https://e \"", "\tendpoint_url = 'https://f' # c", "  Endpoint_URL: https://g",
		"ignore_configured_endpoint_urls = true", "ignore_configured_endpoint_urls = TRUE # c", "  ignore_configured_endpoint_urls = \" true \"",
		"  extra", "=", "= x", "  = x", "  [ -r f ] && cmd", "credential_process = sh -c '", "  # c", "; c", "", "  ", "region = r", "  region = r", "endpoint_url = https://h\r"}
	name := filepath.Join(t.TempDir(), "config")
	t.Setenv("AWS_CONFIG_FILE", name)
	r, found := rand.New(rand.NewPCG(1, 2)), 0
	for range 20000 {
		var b strings.Builder
		b.WriteString("[default]\n")
		for range 2 + r.IntN(9) {
			b.WriteString(lines[r.IntN(len(lines))] + "\n")
		}
		if err := os.WriteFile(name, []byte(b.String()), 0o600); err != nil {
			t.Fatal(err)
		}
		sdk, err := config.LoadSharedConfigProfile(t.Context(), "default", func(o *config.LoadSharedConfigOptions) {
			o.ConfigFiles, o.CredentialsFiles, o.Logger = []string{name}, []string{}, logging.Nop{}
		})
		if err != nil {
			t.Fatalf("%q: %v", b.String(), err)
		}
		want, _, _ := sdk.GetServiceBaseEndpoint(t.Context(), "S3")
		want = cmp.Or(want, sdk.BaseEndpoint)
		got, ignored, err := profileEndpoint("")
		if err != nil || got != want || ignored != aws.ToBool(sdk.IgnoreConfiguredEndpoints) {
			t.Fatalf("%s\n%q, ignored %v, %v; the SDK's %q, %v", b.String(), got, ignored, err, want, aws.ToBool(sdk.IgnoreConfiguredEndpoints))
		}
		if want != "" {
			found++
		}
	}
	if found < 5000 {
		t.Fatalf("only %d files gave an endpoint", found)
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
	cfg, err := SDKConfig(context.Background(), "https://store.example", "auto", "role", false)
	if err != nil || cfg.Region != "auto" {
		t.Fatalf("region %q, %v", cfg.Region, err)
	}
	if _, err := cfg.Credentials.Retrieve(context.Background()); err == nil || !strings.Contains(signed, "/us-west-2/sts/") {
		t.Fatalf("the role's request %q, %v", signed, err)
	}
	t.Setenv("AWS_ACCESS_KEY_ID", "ID")
	if _, err := SDKConfig(context.Background(), "", "", "", false); err == nil || !strings.Contains(err.Error(), "without AWS_SECRET_ACCESS_KEY") {
		t.Fatalf("half a pair: %v", err)
	}
	if _, err := SDKConfig(context.Background(), "", "", "", true); err != nil {
		t.Fatalf("anonymous, half a pair: %v", err)
	}
}
