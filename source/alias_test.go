// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source_test

import (
	"context"
	"encoding/pem"
	"errors"
	"io"
	"maps"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

func TestExpandAliasNonAlias(t *testing.T) {
	in := map[string]string{"region": "us-east-1"}
	for _, addr := range []string{
		"",
		"/local/path",
		"b2",
		"t3/bkt",
		"s3://bkt",
		"s3://bkt/t3://nested",
		"gs://bkt/logs/",
		"az://acct/container",
		"vercel://store_abc",
		"ftp://bkt",
	} {
		got, err := source.ExpandAlias(addr, in)
		if err != nil {
			t.Errorf("%q: unexpected error: %v", addr, err)
			continue
		}
		if got.Scheme != "" || got.Protocol != "" || got.Address != addr ||
			got.AnonymousSafe || got.Pending != nil || got.Implied != nil || !reflect.DeepEqual(got.Options, in) {
			t.Errorf("%q: got %+v", addr, got)
		}
		got.Options["region"] = "mutated"
		if in["region"] != "us-east-1" {
			t.Fatalf("%q: ExpandAlias did not clone Options", addr)
		}
	}
}

func TestExpandAliasOfflineAndByteExactSuffix(t *testing.T) {
	const (
		tigrisEP = "https://t3.storage.dev"
		b2West   = "https://s3.us-west-004.backblazeb2.com"
		b2East   = "https://s3.us-east-005.backblazeb2.com"
		r2EU     = "https://0123456789abcdef0123456789abcdef.eu.r2.cloudflarestorage.com"
		r2Acct   = "0123456789abcdef0123456789abcdef"
	)

	// Set env vars, shared config files and a failing B2 endpoint server to
	// check that ExpandAlias ignores them and makes no network request.
	var b2Hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b2Hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	oldURL := client.B2AuthorizeURL
	client.B2AuthorizeURL = srv.URL
	defer func() { client.B2AuthorizeURL = oldURL }()

	dir := t.TempDir()
	cfgFile := filepath.Join(dir, "config")
	credsFile := filepath.Join(dir, "credentials")
	if err := os.WriteFile(cfgFile, []byte("[default]\nendpoint_url = "+b2East+"\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(credsFile, []byte("[default]\nendpoint_url = "+r2EU+"\naws_access_key_id = 0050123456789abcdef012345\naws_secret_access_key = SECRET\n"), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", cfgFile)
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", credsFile)
	t.Setenv("CLOUDFLARE_ACCOUNT_ID", r2Acct)
	t.Setenv("AWS_ENDPOINT_URL_S3", b2East)
	t.Setenv("AWS_ENDPOINT_URL", r2EU)
	t.Setenv("AWS_ACCESS_KEY_ID", "0050123456789abcdef012345")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")

	for _, tc := range []struct {
		name              string
		address           string
		values            map[string]string
		wantScheme        string
		wantAddress       string
		wantOptions       map[string]string
		wantImplied       map[string]string
		wantAnonymousSafe bool
		wantPending       source.AliasResolution
	}{
		{
			name:              "t3 default",
			address:           "t3://bkt/logs/",
			wantScheme:        "t3",
			wantAddress:       "s3://bkt/logs/",
			wantOptions:       map[string]string{"endpoint_url": tigrisEP, "path_style": "false", "region": "auto"},
			wantImplied:       map[string]string{"endpoint_url": tigrisEP, "path_style": "false", "region": "auto"},
			wantAnonymousSafe: true,
		},
		{
			name:              "tigris uppercase and byte-exact key suffix",
			address:           "TiGrIs://bkt/a%20b/../c//d?q=1#frag@at/my logs/",
			values:            map[string]string{"region": "iad", "path_style": "true", "fips": "false"},
			wantScheme:        "tigris",
			wantAddress:       "s3://bkt/a%20b/../c//d?q=1#frag@at/my logs/",
			wantOptions:       map[string]string{"endpoint_url": tigrisEP, "path_style": "true", "region": "iad", "fips": "false"},
			wantImplied:       map[string]string{"endpoint_url": tigrisEP},
			wantAnonymousSafe: true,
		},
		{
			name:              "t3 with profile is not AnonymousSafe",
			address:           "t3://bkt",
			values:            map[string]string{"profile": "work"},
			wantScheme:        "t3",
			wantAddress:       "s3://bkt",
			wantOptions:       map[string]string{"endpoint_url": tigrisEP, "path_style": "false", "region": "auto", "profile": "work"},
			wantImplied:       map[string]string{"endpoint_url": tigrisEP, "path_style": "false", "region": "auto"},
			wantAnonymousSafe: false,
		},
		{
			name:              "b2 with explicit valid region",
			address:           "B2://bkt/prefix%2Fraw",
			values:            map[string]string{"region": "us-west-004"},
			wantScheme:        "b2",
			wantAddress:       "s3://bkt/prefix%2Fraw",
			wantOptions:       map[string]string{"endpoint_url": b2West, "region": "us-west-004"},
			wantImplied:       map[string]string{"endpoint_url": b2West},
			wantAnonymousSafe: true,
		},
		{
			name:              "b2 with region and credentials_file is not AnonymousSafe",
			address:           "b2://bkt",
			values:            map[string]string{"region": "us-west-004", "credentials_file": "/tmp/creds"},
			wantScheme:        "b2",
			wantAddress:       "s3://bkt",
			wantOptions:       map[string]string{"endpoint_url": b2West, "region": "us-west-004", "credentials_file": "/tmp/creds"},
			wantImplied:       map[string]string{"endpoint_url": b2West},
			wantAnonymousSafe: false,
		},
		{
			name:              "b2 with explicit valid endpoint is offline but not AnonymousSafe",
			address:           "b2://bkt",
			values:            map[string]string{"endpoint_url": b2West},
			wantScheme:        "b2",
			wantAddress:       "s3://bkt",
			wantOptions:       map[string]string{"endpoint_url": b2West, "region": "us-west-004"},
			wantImplied:       map[string]string{"region": "us-west-004"},
			wantAnonymousSafe: false,
		},
		{
			name:              "b2 with matching endpoint and region",
			address:           "b2://bkt",
			values:            map[string]string{"endpoint_url": b2West, "region": "us-west-004"},
			wantScheme:        "b2",
			wantAddress:       "s3://bkt",
			wantOptions:       map[string]string{"endpoint_url": b2West, "region": "us-west-004"},
			wantImplied:       nil,
			wantAnonymousSafe: false,
		},
		{
			name:              "b2 without region or endpoint is pending lookup",
			address:           "b2://bkt/logs/",
			wantScheme:        "b2",
			wantAddress:       "s3://bkt/logs/",
			wantOptions:       nil,
			wantImplied:       nil,
			wantAnonymousSafe: false,
			wantPending:       source.AliasReaderLookup,
		},
		{
			name:              "r2 without endpoint is pending env even with CLOUDFLARE_ACCOUNT_ID set",
			address:           "R2://bkt/a%20b",
			wantScheme:        "r2",
			wantAddress:       "s3://bkt/a%20b",
			wantOptions:       map[string]string{"region": "auto"},
			wantImplied:       map[string]string{"region": "auto"},
			wantAnonymousSafe: false,
			wantPending:       source.AliasReaderEnv,
		},
		{
			name:              "r2 preserves caller region",
			address:           "r2://bkt",
			values:            map[string]string{"region": "wnam"},
			wantScheme:        "r2",
			wantAddress:       "s3://bkt",
			wantOptions:       map[string]string{"region": "wnam"},
			wantImplied:       nil,
			wantAnonymousSafe: false,
			wantPending:       source.AliasReaderEnv,
		},
		{
			name:              "r2 with explicit R2 endpoint completes offline and is not AnonymousSafe",
			address:           "r2://bkt",
			values:            map[string]string{"endpoint_url": r2EU},
			wantScheme:        "r2",
			wantAddress:       "s3://bkt",
			wantOptions:       map[string]string{"endpoint_url": r2EU, "region": "auto"},
			wantImplied:       map[string]string{"region": "auto"},
			wantAnonymousSafe: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			orig := maps.Clone(tc.values)
			got, err := source.ExpandAlias(tc.address, tc.values)
			if err != nil {
				t.Fatalf("ExpandAlias: %v", err)
			}
			if got.Scheme != tc.wantScheme || got.Protocol != "s3" ||
				got.Address != tc.wantAddress || got.AnonymousSafe != tc.wantAnonymousSafe ||
				!reflect.DeepEqual(got.Options, tc.wantOptions) || !reflect.DeepEqual(got.Implied, tc.wantImplied) {
				t.Errorf("got %+v", got)
			}
			if tc.wantPending == "" {
				if got.Pending != nil {
					t.Errorf("Pending = %+v, want nil", got.Pending)
				}
			} else if got.Pending == nil || got.Pending.Scheme() != tc.wantScheme || got.Pending.Protocol() != "s3" ||
				got.Pending.Address() != tc.wantAddress || got.Pending.Resolution() != tc.wantPending {
				t.Errorf("Pending = (%q, %q, %q, %q), want (%q, s3, %q, %q)",
					got.Pending.Scheme(), got.Pending.Protocol(), got.Pending.Address(), got.Pending.Resolution(),
					tc.wantScheme, tc.wantAddress, tc.wantPending)
			}
			if !reflect.DeepEqual(tc.values, orig) {
				t.Errorf("ExpandAlias mutated input map: got %v, want %v", tc.values, orig)
			}
		})
	}
	if b2Hits.Load() != 0 {
		t.Fatalf("ExpandAlias made %d network requests, want 0", b2Hits.Load())
	}
}

func TestExpandAliasRefusesAndRedacts(t *testing.T) {
	const (
		secret = "TOPSECRETVALUE"
		b2West = "https://s3.us-west-004.backblazeb2.com"
		b2East = "https://s3.us-east-005.backblazeb2.com"
		r2EU   = "https://0123456789abcdef0123456789abcdef.eu.r2.cloudflarestorage.com"
	)
	for _, tc := range []struct {
		name       string
		address    string
		values     map[string]string
		wantOption string
	}{
		{"b2 missing bucket", "b2://", nil, ""},
		{"b2 empty bucket with prefix", "b2:///prefix", nil, ""},
		{"r2 missing bucket", "r2://", nil, ""},
		{"t3 missing bucket", "t3://", nil, ""},
		{"b2 credentials in URI", "b2://u:" + secret + "@bkt/logs/", nil, ""},
		{"t3 credentials in URI", "t3://u:" + secret + "@bkt", nil, ""},
		{"r2 query in authority", "r2://bkt?sig=" + secret, nil, ""},
		{"b2 fragment in authority", "b2://bkt#" + secret, nil, ""},
		{"b2 NUL in authority", "b2://bkt\x00" + secret, nil, ""},
		{"t3 empty profile option", "t3://bkt", map[string]string{"profile": ""}, "profile"},
		{"t3 empty credentials_file option", "t3://bkt", map[string]string{"credentials_file": ""}, "credentials_file"},
		{"t3 empty ca_bundle option", "t3://bkt", map[string]string{"ca_bundle": ""}, "ca_bundle"},
		{"t3 empty endpoint_url option", "t3://bkt", map[string]string{"endpoint_url": ""}, "endpoint_url"},
		{"b2 empty region option", "b2://bkt", map[string]string{"region": ""}, "region"},
		{"t3 unknown empty option", "t3://bkt", map[string]string{"unknown_opt": ""}, "unknown_opt"},
		{"t3 unknown non-empty option", "t3://bkt", map[string]string{"unknown_opt": secret}, "unknown_opt"},
		{"t3 invalid path_style bool", "t3://bkt", map[string]string{"path_style": "garbage"}, "path_style"},
		{"t3 invalid compat enum", "t3://bkt", map[string]string{"compat": "minio"}, "compat"},
		{"t3 invalid region pattern", "t3://bkt", map[string]string{"region": "x.evil.example/"}, "region"},
		{"t3 fips incompatible with endpoint", "t3://bkt", map[string]string{"fips": "true"}, "fips"},
		{"t3 dualstack incompatible with endpoint", "t3://bkt", map[string]string{"dualstack": "true"}, "dualstack"},
		{"b2 dualstack without region rejected offline", "b2://bkt", map[string]string{"dualstack": "true"}, "dualstack"},
		{"b2 dualstack with region rejected offline", "b2://bkt", map[string]string{"region": "us-west-004", "dualstack": "true"}, "dualstack"},
		{"b2 fips without region rejected offline", "b2://bkt", map[string]string{"fips": "true"}, "fips"},
		{"r2 fips without endpoint rejected offline", "r2://bkt", map[string]string{"fips": "true"}, "fips"},
		{"r2 dualstack with endpoint rejected offline", "r2://bkt", map[string]string{"endpoint_url": r2EU, "dualstack": "true"}, "dualstack"},
		{"t3 explicit endpoint", "t3://bkt", map[string]string{"endpoint_url": "https://" + secret + ".example"}, "endpoint_url"},
		{"tigris explicit endpoint", "tigris://bkt", map[string]string{"endpoint_url": "https://store.example"}, "endpoint_url"},
		{"b2 non-B2 endpoint", "b2://bkt", map[string]string{"endpoint_url": r2EU}, "endpoint_url"},
		{"b2 unsafe endpoint with secret", "b2://bkt", map[string]string{"endpoint_url": "https://u:" + secret + "@s3.us-west-004.backblazeb2.com"}, "endpoint_url"},
		{"b2 AWS region", "b2://bkt", map[string]string{"region": "us-east-1"}, "region"},
		{"b2 secret in invalid region not quoted", "b2://bkt", map[string]string{"region": secret}, "region"},
		{"b2 contradictory endpoint and region", "b2://bkt", map[string]string{"endpoint_url": b2West, "region": "us-east-005"}, "region"},
		{"b2 valid endpoint with AWS region", "b2://bkt", map[string]string{"endpoint_url": b2East, "region": "us-east-1"}, "region"},
		{"r2 non-R2 endpoint", "r2://bkt", map[string]string{"endpoint_url": b2East}, "endpoint_url"},
		{"r2 unsafe endpoint with secret", "r2://bkt", map[string]string{"endpoint_url": "https://u:" + secret + "@0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com"}, "endpoint_url"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := source.ExpandAlias(tc.address, tc.values)
			if err == nil || got.Scheme != "" || got.AnonymousSafe || got.Pending != nil {
				t.Fatalf("got %+v, err %v; want error", got, err)
			}
			if !errors.Is(err, listing.ErrInvalidRequest) {
				t.Errorf("err = %v, want listing.ErrInvalidRequest", err)
			}
			var oe *source.OptionError
			if errors.As(err, &oe) != (tc.wantOption != "") || oe != nil && oe.Option != tc.wantOption {
				t.Errorf("err = %v, want OptionError for %q", err, tc.wantOption)
			}
			if strings.Contains(err.Error(), secret) {
				t.Errorf("err leaked secret: %q", err.Error())
			}
		})
	}
}

func TestResolveAlias(t *testing.T) {
	const (
		account = "0123456789abcdef0123456789abcdef"
		b2Key   = "0050123456789abcdef012345"
		secret  = "K005TOPSECRET"
		east    = "https://s3.us-east-005.backblazeb2.com"
		west    = "https://s3.us-west-004.backblazeb2.com"
		r2      = "https://" + account + ".r2.cloudflarestorage.com"
		r2EU    = "https://" + account + ".eu.r2.cloudflarestorage.com"
	)

	t.Run("nil and zero lookup refused with zero requests", func(t *testing.T) {
		var hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			io.WriteString(w, `{"apiInfo":{"storageApi":{"s3ApiUrl":"`+east+`"}}}`)
		}))
		defer srv.Close()
		oldURL := client.B2AuthorizeURL
		client.B2AuthorizeURL = srv.URL
		defer func() { client.B2AuthorizeURL = oldURL }()

		s3test.NoCredentials(t)
		t.Setenv("AWS_ACCESS_KEY_ID", b2Key)
		t.Setenv("AWS_SECRET_ACCESS_KEY", secret)
		t.Setenv("CLOUDFLARE_ACCOUNT_ID", account)

		var zero source.AliasLookup
		if zero.Scheme() != "" || zero.Address() != "" || zero.Protocol() != "" || zero.Resolution() != "" {
			t.Fatalf("zero AliasLookup accessors non-empty")
		}
		var nilLookup *source.AliasLookup
		if nilLookup.Scheme() != "" || nilLookup.Address() != "" || nilLookup.Protocol() != "" || nilLookup.Resolution() != "" {
			t.Fatalf("nil AliasLookup accessors non-empty")
		}

		for _, tc := range []struct {
			name string
			p    *source.AliasLookup
		}{
			{"nil", nil},
			{"zero", &source.AliasLookup{}},
		} {
			if _, err := source.ResolveAlias(t.Context(), tc.p, source.ResolveAliasOptions{}); !errors.Is(err, listing.ErrInvalidRequest) {
				t.Errorf("%s: err = %v, want ErrInvalidRequest", tc.name, err)
			}
		}
		if hits.Load() != 0 {
			t.Fatalf("invalid lookups sent %d network requests, want 0", hits.Load())
		}
	})

	t.Run("inherits profile, credentials_file and ca_bundle from ExpandAlias and rejects conflicts", func(t *testing.T) {
		var asked []string
		tlsSrv := httptest.NewTLSServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			id, _, _ := r.BasicAuth()
			asked = append(asked, id)
			io.WriteString(w, `{"apiInfo":{"storageApi":{"s3ApiUrl":"`+east+`"}}}`)
		}))
		defer tlsSrv.Close()
		oldURL := client.B2AuthorizeURL
		client.B2AuthorizeURL = tlsSrv.URL
		defer func() { client.B2AuthorizeURL = oldURL }()

		dir := t.TempDir()
		caFile := filepath.Join(dir, "ca.pem")
		if err := os.WriteFile(caFile, pem.EncodeToMemory(&pem.Block{Type: "CERTIFICATE", Bytes: tlsSrv.Certificate().Raw}), 0o600); err != nil {
			t.Fatal(err)
		}
		credsFile := filepath.Join(dir, "creds")
		if err := os.WriteFile(credsFile, []byte("[archive]\naws_access_key_id = "+b2Key+"\naws_secret_access_key = "+secret+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}

		s3test.NoCredentials(t)
		// Default environment holds an AWS key, which would fail if ResolveAlias
		// ignored the profile/credentials_file supplied to ExpandAlias.
		t.Setenv("AWS_ACCESS_KEY_ID", "AKIAIOSFODNN7EXAMPLE")
		t.Setenv("AWS_SECRET_ACCESS_KEY", "WRONGSECRET")

		exp, err := source.ExpandAlias("b2://bkt/data/", map[string]string{
			"profile":          "archive",
			"credentials_file": credsFile,
			"ca_bundle":        caFile,
		})
		if err != nil || exp.Pending == nil {
			t.Fatalf("ExpandAlias: %+v, %v", exp, err)
		}

		// Empty ResolveAliasOptions inherits profile, credentials_file and ca_bundle.
		res, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{})
		if err != nil {
			t.Fatalf("ResolveAlias inheriting ExpandAlias options: %v", err)
		}
		if len(asked) != 1 || asked[0] != b2Key || res.Options["endpoint_url"] != east || res.Options["region"] != "us-east-005" {
			t.Fatalf("got %+v, asked=%q", res, asked)
		}

		// Matching ResolveAliasOptions also succeeds.
		asked = nil
		if _, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{
			Profile: "archive", CredentialsFile: credsFile, CABundle: caFile,
		}); err != nil || len(asked) != 1 {
			t.Fatalf("matching ResolveAliasOptions: asked=%q, err=%v", asked, err)
		}

		// Contradictory ResolveAliasOptions are refused before any request.
		asked = nil
		for _, tc := range []struct {
			option string
			opts   source.ResolveAliasOptions
		}{
			{"profile", source.ResolveAliasOptions{Profile: "other"}},
			{"credentials_file", source.ResolveAliasOptions{CredentialsFile: filepath.Join(dir, "other")}},
			{"ca_bundle", source.ResolveAliasOptions{CABundle: filepath.Join(dir, "other.pem")}},
		} {
			_, err := source.ResolveAlias(t.Context(), exp.Pending, tc.opts)
			var oe *source.OptionError
			if !errors.Is(err, listing.ErrInvalidRequest) || !errors.As(err, &oe) || oe.Option != tc.option {
				t.Errorf("contradictory %s: err = %v, want OptionError(%q)", tc.option, err, tc.option)
			}
		}
		if len(asked) != 0 {
			t.Fatalf("contradictory ResolveAliasOptions made %d requests, want 0", len(asked))
		}
	})

	t.Run("r2 account and configured endpoint precedence", func(t *testing.T) {
		s3test.NoCredentials(t)
		t.Setenv("CLOUDFLARE_ACCOUNT_ID", account)
		t.Setenv("AWS_ENDPOINT_URL_S3", east) // non-R2 endpoint must be ignored

		exp, err := source.ExpandAlias("r2://bkt/a%20b", nil)
		if err != nil || exp.Pending == nil {
			t.Fatalf("ExpandAlias: %+v, %v", exp, err)
		}
		res, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{})
		if err != nil {
			t.Fatal(err)
		}
		if res.Address != "s3://bkt/a%20b" ||
			!reflect.DeepEqual(res.Options, map[string]string{"endpoint_url": r2, "region": "auto"}) ||
			!reflect.DeepEqual(res.Implied, map[string]string{"endpoint_url": r2, "region": "auto"}) ||
			!reflect.DeepEqual(res.Discovered, map[string]string{"endpoint_url": r2}) {
			t.Fatalf("got %+v", res)
		}

		// Calling ResolveAlias again with an R2 configured endpoint overrides
		// CLOUDFLARE_ACCOUNT_ID and proves exp.Pending was not mutated.
		t.Setenv("AWS_ENDPOINT_URL_S3", r2EU)
		res2, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{})
		if err != nil || res2.Options["endpoint_url"] != r2EU || res2.Options["region"] != "auto" {
			t.Fatalf("second resolve: %+v, %v", res2, err)
		}

		// Caller-supplied region is preserved through ResolveAlias.
		expCustom, err := source.ExpandAlias("r2://bkt", map[string]string{"region": "wnam"})
		if err != nil || expCustom.Pending == nil {
			t.Fatalf("ExpandAlias custom region: %+v, %v", expCustom, err)
		}
		resCustom, err := source.ResolveAlias(t.Context(), expCustom.Pending, source.ResolveAliasOptions{})
		if err != nil || !reflect.DeepEqual(resCustom.Options, map[string]string{"endpoint_url": r2EU, "region": "wnam"}) ||
			!reflect.DeepEqual(resCustom.Implied, map[string]string{"endpoint_url": r2EU}) {
			t.Fatalf("custom region resolve: %+v, %v", resCustom, err)
		}
	})

	t.Run("r2 missing and invalid CLOUDFLARE_ACCOUNT_ID", func(t *testing.T) {
		s3test.NoCredentials(t)
		exp, err := source.ExpandAlias("r2://bkt", nil)
		if err != nil || exp.Pending == nil {
			t.Fatal(err)
		}

		t.Setenv("CLOUDFLARE_ACCOUNT_ID", "")
		if _, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{}); !errors.Is(err, listing.ErrInvalidRequest) || strings.Contains(err.Error(), "--endpoint-url") {
			t.Errorf("missing account: %v", err)
		}

		t.Setenv("CLOUDFLARE_ACCOUNT_ID", "evil.example/x")
		if _, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{}); !errors.Is(err, listing.ErrInvalidRequest) {
			t.Errorf("invalid account: %v", err)
		}
	})

	t.Run("malformed matching configured endpoint is refused without fallback", func(t *testing.T) {
		var b2Hits atomic.Int32
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			b2Hits.Add(1)
			io.WriteString(w, `{"apiInfo":{"storageApi":{"s3ApiUrl":"`+east+`"}}}`)
		}))
		defer srv.Close()
		oldURL := client.B2AuthorizeURL
		client.B2AuthorizeURL = srv.URL
		defer func() { client.B2AuthorizeURL = oldURL }()

		s3test.NoCredentials(t)
		t.Setenv("AWS_ACCESS_KEY_ID", b2Key)
		t.Setenv("AWS_SECRET_ACCESS_KEY", secret)
		t.Setenv("CLOUDFLARE_ACCOUNT_ID", account)

		expB2, err := source.ExpandAlias("b2://bkt", nil)
		if err != nil || expB2.Pending == nil {
			t.Fatal(err)
		}
		for _, bad := range []string{
			"https://user:" + secret + "@s3.us-west-004.backblazeb2.com",
			"https://s3.us-west-004.backblazeb2.com/?token=" + secret,
			"ftp://s3.us-west-004.backblazeb2.com",
			"https://s3.us-west-004.backblazeb2.com/%ZZ",
			"https://user:" + secret + "@s3.us-west-004.backblazeb2.com:443/%ZZ",
		} {
			t.Setenv("AWS_ENDPOINT_URL_S3", bad)
			if _, err := source.ResolveAlias(t.Context(), expB2.Pending, source.ResolveAliasOptions{}); !errors.Is(err, listing.ErrInvalidRequest) || strings.Contains(err.Error(), secret) {
				t.Errorf("b2 bad configured endpoint %q: err = %v", bad, err)
			}
		}
		if b2Hits.Load() != 0 {
			t.Fatalf("malformed matching B2 endpoint triggered %d authorization requests, want 0", b2Hits.Load())
		}

		expR2, err := source.ExpandAlias("r2://bkt", nil)
		if err != nil || expR2.Pending == nil {
			t.Fatal(err)
		}
		for _, bad := range []string{
			"https://user:" + secret + "@" + account + ".r2.cloudflarestorage.com",
			"https://" + account + ".r2.cloudflarestorage.com/?sig=" + secret,
			"https://" + account + ".r2.cloudflarestorage.com/%ZZ",
		} {
			t.Setenv("AWS_ENDPOINT_URL_S3", bad)
			if _, err := source.ResolveAlias(t.Context(), expR2.Pending, source.ResolveAliasOptions{}); !errors.Is(err, listing.ErrInvalidRequest) || strings.Contains(err.Error(), secret) {
				t.Errorf("r2 bad configured endpoint %q: err = %v", bad, err)
			}
		}
	})

	t.Run("b2 lookup, configured endpoint, credentials file and safeguards", func(t *testing.T) {
		var redirectHits atomic.Int32
		redirectTarget := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			redirectHits.Add(1)
			io.WriteString(w, `{"apiInfo":{"storageApi":{"s3ApiUrl":"`+east+`"}}}`)
		}))
		defer redirectTarget.Close()

		var hits atomic.Int32
		var status atomic.Int32
		status.Store(http.StatusOK)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			st := int(status.Load())
			if st == http.StatusFound {
				w.Header().Set("Location", redirectTarget.URL)
				w.WriteHeader(st)
				return
			}
			if st != http.StatusOK {
				w.WriteHeader(st)
				return
			}
			io.WriteString(w, `{"apiInfo":{"storageApi":{"s3ApiUrl":"`+east+`"}}}`)
		}))
		defer srv.Close()
		oldURL := client.B2AuthorizeURL
		client.B2AuthorizeURL = srv.URL
		defer func() { client.B2AuthorizeURL = oldURL }()

		exp, err := source.ExpandAlias("b2://bkt/logs/", nil)
		if err != nil || exp.Pending == nil {
			t.Fatalf("ExpandAlias: %+v, %v", exp, err)
		}

		// Configured B2 endpoint requires 0 network requests.
		s3test.NoCredentials(t)
		t.Setenv("AWS_ENDPOINT_URL_S3", west)
		res, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{Anonymous: true})
		if err != nil || hits.Load() != 0 ||
			!reflect.DeepEqual(res.Options, map[string]string{"endpoint_url": west, "region": "us-west-004"}) {
			t.Fatalf("configured B2 endpoint: %+v, hits=%d, err=%v", res, hits.Load(), err)
		}

		// Non-B2 configured endpoint is ignored and lookup runs with credentials file.
		t.Setenv("AWS_ENDPOINT_URL_S3", r2)
		credsFile := filepath.Join(t.TempDir(), "creds")
		if err := os.WriteFile(credsFile, []byte("[b2prof]\naws_access_key_id = "+b2Key+"\naws_secret_access_key = "+secret+"\n"), 0o600); err != nil {
			t.Fatal(err)
		}
		res, err = source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{
			Profile:         "b2prof",
			CredentialsFile: credsFile,
			RequestTimeout:  5 * time.Second,
		})
		if err != nil || hits.Load() != 1 ||
			!reflect.DeepEqual(res.Options, map[string]string{"endpoint_url": east, "region": "us-east-005"}) ||
			!reflect.DeepEqual(res.Discovered, map[string]string{"endpoint_url": east, "region": "us-east-005"}) {
			t.Fatalf("lookup B2 endpoint: %+v, hits=%d, err=%v", res, hits.Load(), err)
		}

		// Anonymous refusal (0 requests, provider-neutral error with no CLI flags).
		hits.Store(0)
		if _, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{Anonymous: true}); !errors.Is(err, listing.ErrInvalidRequest) || hits.Load() != 0 || strings.Contains(err.Error(), "--s3-region") {
			t.Errorf("anonymous: hits=%d, err=%v", hits.Load(), err)
		}

		// NoVerifySSL refusal (0 requests, provider-neutral error with no CLI flags).
		if _, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{Profile: "b2prof", CredentialsFile: credsFile, NoVerifySSL: true}); !errors.Is(err, listing.ErrInvalidRequest) || hits.Load() != 0 || strings.Contains(err.Error(), "--no-verify-ssl") || strings.Contains(err.Error(), "--s3-region") {
			t.Errorf("NoVerifySSL: hits=%d, err=%v", hits.Load(), err)
		}

		// Non-B2 key is not sent (0 requests, ErrAuth).
		t.Setenv("AWS_ACCESS_KEY_ID", "AKIAIOSFODNN7EXAMPLE")
		t.Setenv("AWS_SECRET_ACCESS_KEY", secret)
		if _, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{}); !errors.Is(err, listing.ErrAuth) || hits.Load() != 0 || strings.Contains(err.Error(), secret) {
			t.Errorf("AWS key: hits=%d, err=%v", hits.Load(), err)
		}

		// Session token with a B2-shaped key is refused without sending a request.
		t.Setenv("AWS_ACCESS_KEY_ID", b2Key)
		t.Setenv("AWS_SECRET_ACCESS_KEY", secret)
		t.Setenv("AWS_SESSION_TOKEN", "SESSIONSECRET")
		if _, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{}); !errors.Is(err, listing.ErrAuth) || hits.Load() != 0 || strings.Contains(err.Error(), secret) || strings.Contains(err.Error(), "SESSIONSECRET") {
			t.Errorf("session token: hits=%d, err=%v", hits.Load(), err)
		}
		t.Setenv("AWS_SESSION_TOKEN", "")

		// Redirect from b2_authorize_account is never followed.
		status.Store(http.StatusFound)
		if _, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{Profile: "b2prof", CredentialsFile: credsFile}); err == nil || redirectHits.Load() != 0 || strings.Contains(err.Error(), secret) {
			t.Errorf("redirect: redirectHits=%d, err=%v", redirectHits.Load(), err)
		}

		// 401 unauthorized classifies as ErrAuth and CredentialError without leaking secret.
		status.Store(http.StatusUnauthorized)
		var ce *objhttp.CredentialError
		if _, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{Profile: "b2prof", CredentialsFile: credsFile}); !errors.Is(err, listing.ErrAuth) || !errors.As(err, &ce) || strings.Contains(err.Error(), secret) {
			t.Errorf("401 unauthorized: err=%v", err)
		}

		// Context cancellation preserves cause.
		sentinel := errors.New("caller canceled")
		ctx, cancel := context.WithCancelCause(t.Context())
		cancel(sentinel)
		if _, err := source.ResolveAlias(ctx, exp.Pending, source.ResolveAliasOptions{Profile: "b2prof", CredentialsFile: credsFile}); !errors.Is(err, sentinel) {
			t.Errorf("canceled: err=%v, want %v", err, sentinel)
		}
	})
}
