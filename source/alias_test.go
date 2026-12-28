// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source_test

import (
	"context"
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
		if got.Aliased || got.Scheme != "" || got.Protocol != "" || got.Address != addr ||
			got.PublicSafe || got.Pending != nil || got.Implied != nil || !reflect.DeepEqual(got.Options, in) {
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

	// Prove ExpandAlias performs zero env, profile or network reads by setting
	// all of them and wiring a failing/counting B2 endpoint server.
	var b2Hits atomic.Int32
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		b2Hits.Add(1)
		w.WriteHeader(http.StatusInternalServerError)
	}))
	defer srv.Close()
	oldURL := client.B2AuthorizeURL
	client.B2AuthorizeURL = srv.URL
	defer func() { client.B2AuthorizeURL = oldURL }()

	t.Setenv("CLOUDFLARE_ACCOUNT_ID", r2Acct)
	t.Setenv("AWS_ENDPOINT_URL_S3", b2East)
	t.Setenv("AWS_ENDPOINT_URL", r2EU)
	t.Setenv("AWS_ACCESS_KEY_ID", "0050123456789abcdef012345")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "SECRET")

	for _, tc := range []struct {
		name           string
		address        string
		values         map[string]string
		wantScheme     string
		wantAddress    string
		wantOptions    map[string]string
		wantImplied    map[string]string
		wantPublicSafe bool
		wantPending    source.AliasResolution
	}{
		{
			name:           "t3 default",
			address:        "t3://bkt/logs/",
			wantScheme:     "t3",
			wantAddress:    "s3://bkt/logs/",
			wantOptions:    map[string]string{"endpoint_url": tigrisEP, "path_style": "false", "region": "auto"},
			wantImplied:    map[string]string{"endpoint_url": tigrisEP, "path_style": "false", "region": "auto"},
			wantPublicSafe: true,
		},
		{
			name:           "tigris uppercase and byte-exact key suffix",
			address:        "TiGrIs://bkt/a%20b/../c//d?q=1#frag@at/my logs/",
			values:         map[string]string{"region": "iad", "path_style": "true"},
			wantScheme:     "tigris",
			wantAddress:    "s3://bkt/a%20b/../c//d?q=1#frag@at/my logs/",
			wantOptions:    map[string]string{"endpoint_url": tigrisEP, "path_style": "true", "region": "iad"},
			wantImplied:    map[string]string{"endpoint_url": tigrisEP},
			wantPublicSafe: true,
		},
		{
			name:           "t3 with profile is not PublicSafe",
			address:        "t3://bkt",
			values:         map[string]string{"profile": "work"},
			wantScheme:     "t3",
			wantAddress:    "s3://bkt",
			wantOptions:    map[string]string{"endpoint_url": tigrisEP, "path_style": "false", "region": "auto", "profile": "work"},
			wantImplied:    map[string]string{"endpoint_url": tigrisEP, "path_style": "false", "region": "auto"},
			wantPublicSafe: false,
		},
		{
			name:           "b2 with explicit valid region",
			address:        "B2://bkt/prefix%2Fraw",
			values:         map[string]string{"region": "us-west-004"},
			wantScheme:     "b2",
			wantAddress:    "s3://bkt/prefix%2Fraw",
			wantOptions:    map[string]string{"endpoint_url": b2West, "region": "us-west-004"},
			wantImplied:    map[string]string{"endpoint_url": b2West},
			wantPublicSafe: true,
		},
		{
			name:           "b2 with region and credentials_file is not PublicSafe",
			address:        "b2://bkt",
			values:         map[string]string{"region": "us-west-004", "credentials_file": "/tmp/creds"},
			wantScheme:     "b2",
			wantAddress:    "s3://bkt",
			wantOptions:    map[string]string{"endpoint_url": b2West, "region": "us-west-004", "credentials_file": "/tmp/creds"},
			wantImplied:    map[string]string{"endpoint_url": b2West},
			wantPublicSafe: false,
		},
		{
			name:           "b2 with explicit valid endpoint is offline but not PublicSafe",
			address:        "b2://bkt",
			values:         map[string]string{"endpoint_url": b2West},
			wantScheme:     "b2",
			wantAddress:    "s3://bkt",
			wantOptions:    map[string]string{"endpoint_url": b2West, "region": "us-west-004"},
			wantImplied:    map[string]string{"region": "us-west-004"},
			wantPublicSafe: false,
		},
		{
			name:           "b2 with matching endpoint and region",
			address:        "b2://bkt",
			values:         map[string]string{"endpoint_url": b2West, "region": "us-west-004"},
			wantScheme:     "b2",
			wantAddress:    "s3://bkt",
			wantOptions:    map[string]string{"endpoint_url": b2West, "region": "us-west-004"},
			wantImplied:    nil,
			wantPublicSafe: false,
		},
		{
			name:           "b2 without region or endpoint is pending lookup",
			address:        "b2://bkt/logs/",
			wantScheme:     "b2",
			wantAddress:    "s3://bkt/logs/",
			wantOptions:    nil,
			wantImplied:    nil,
			wantPublicSafe: false,
			wantPending:    source.AliasReaderLookup,
		},
		{
			name:           "r2 without endpoint is pending env even with CLOUDFLARE_ACCOUNT_ID set",
			address:        "R2://bkt/a%20b",
			wantScheme:     "r2",
			wantAddress:    "s3://bkt/a%20b",
			wantOptions:    map[string]string{"region": "auto"},
			wantImplied:    map[string]string{"region": "auto"},
			wantPublicSafe: false,
			wantPending:    source.AliasReaderEnv,
		},
		{
			name:           "r2 preserves caller region",
			address:        "r2://bkt",
			values:         map[string]string{"region": "wnam"},
			wantScheme:     "r2",
			wantAddress:    "s3://bkt",
			wantOptions:    map[string]string{"region": "wnam"},
			wantImplied:    nil,
			wantPublicSafe: false,
			wantPending:    source.AliasReaderEnv,
		},
		{
			name:           "r2 with explicit R2 endpoint completes offline and is not PublicSafe",
			address:        "r2://bkt",
			values:         map[string]string{"endpoint_url": r2EU},
			wantScheme:     "r2",
			wantAddress:    "s3://bkt",
			wantOptions:    map[string]string{"endpoint_url": r2EU, "region": "auto"},
			wantImplied:    map[string]string{"region": "auto"},
			wantPublicSafe: false,
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			orig := maps.Clone(tc.values)
			got, err := source.ExpandAlias(tc.address, tc.values)
			if err != nil {
				t.Fatalf("ExpandAlias: %v", err)
			}
			if !got.Aliased || got.Scheme != tc.wantScheme || got.Protocol != "s3" ||
				got.Address != tc.wantAddress || got.PublicSafe != tc.wantPublicSafe ||
				!reflect.DeepEqual(got.Options, tc.wantOptions) || !reflect.DeepEqual(got.Implied, tc.wantImplied) {
				t.Errorf("got %+v", got)
			}
			if tc.wantPending == "" {
				if got.Pending != nil {
					t.Errorf("Pending = %+v, want nil", got.Pending)
				}
			} else if got.Pending == nil || got.Pending.Scheme != tc.wantScheme || got.Pending.Protocol != "s3" || got.Pending.Resolution != tc.wantPending {
				t.Errorf("Pending = %+v, want resolution %q", got.Pending, tc.wantPending)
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
		wantSubstr string
	}{
		{"b2 missing bucket", "b2://", nil, "", "s3://bucket"},
		{"b2 empty bucket with prefix", "b2:///prefix", nil, "", "s3://bucket"},
		{"r2 missing bucket", "r2://", nil, "", "s3://bucket"},
		{"t3 missing bucket", "t3://", nil, "", "s3://bucket"},
		{"b2 credentials in URI", "b2://u:" + secret + "@bkt/logs/", nil, "", "[redacted]"},
		{"t3 credentials in URI", "t3://u:" + secret + "@bkt", nil, "", "[redacted]"},
		{"r2 query in authority", "r2://bkt?sig=" + secret, nil, "", "[redacted]"},
		{"b2 fragment in authority", "b2://bkt#" + secret, nil, "", "[redacted]"},
		{"t3 explicit endpoint", "t3://bkt", map[string]string{"endpoint_url": "https://" + secret + ".example"}, "endpoint_url", "leave out endpoint_url"},
		{"tigris explicit endpoint", "tigris://bkt", map[string]string{"endpoint_url": "https://store.example"}, "endpoint_url", "leave out endpoint_url"},
		{"b2 non-B2 endpoint", "b2://bkt", map[string]string{"endpoint_url": r2EU}, "endpoint_url", "use s3://BUCKET with this"},
		{"b2 unsafe endpoint with secret", "b2://bkt", map[string]string{"endpoint_url": "https://u:" + secret + "@s3.us-west-004.backblazeb2.com"}, "endpoint_url", "without user information"},
		{"b2 AWS region", "b2://bkt", map[string]string{"region": "us-east-1"}, "region", "not a Backblaze B2 region"},
		{"b2 secret in invalid region not quoted", "b2://bkt", map[string]string{"region": secret}, "region", "not a Backblaze B2 region"},
		{"b2 contradictory endpoint and region", "b2://bkt", map[string]string{"endpoint_url": b2West, "region": "us-east-005"}, "region", "conflicts with endpoint_url region us-west-004"},
		{"b2 valid endpoint with AWS region", "b2://bkt", map[string]string{"endpoint_url": b2East, "region": "us-east-1"}, "region", "not a Backblaze B2 region"},
		{"r2 non-R2 endpoint", "r2://bkt", map[string]string{"endpoint_url": b2East}, "endpoint_url", "use s3://BUCKET with this"},
		{"r2 unsafe endpoint with secret", "r2://bkt", map[string]string{"endpoint_url": "https://u:" + secret + "@0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com"}, "endpoint_url", "without user information"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			got, err := source.ExpandAlias(tc.address, tc.values)
			if err == nil || got.Aliased {
				t.Fatalf("got %+v, err %v; want error", got, err)
			}
			if !errors.Is(err, listing.ErrInvalidRequest) {
				t.Errorf("err = %v, want listing.ErrInvalidRequest", err)
			}
			var oe *source.OptionError
			if errors.As(err, &oe) != (tc.wantOption != "") || oe != nil && oe.Option != tc.wantOption {
				t.Errorf("err = %v, want OptionError for %q", err, tc.wantOption)
			}
			if !strings.Contains(err.Error(), tc.wantSubstr) {
				t.Errorf("err = %q, want substring %q", err.Error(), tc.wantSubstr)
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

	t.Run("nil and empty lookup", func(t *testing.T) {
		for _, p := range []*source.AliasLookup{nil, {}, {Scheme: "unknown"}} {
			if _, err := source.ResolveAlias(t.Context(), p, source.ResolveAliasOptions{}); !errors.Is(err, listing.ErrInvalidRequest) {
				t.Errorf("%+v: err = %v, want ErrInvalidRequest", p, err)
			}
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
		if _, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{}); !errors.Is(err, listing.ErrInvalidRequest) || !strings.Contains(err.Error(), "set CLOUDFLARE_ACCOUNT_ID") {
			t.Errorf("missing account: %v", err)
		}

		t.Setenv("CLOUDFLARE_ACCOUNT_ID", "evil.example/x")
		if _, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{}); !errors.Is(err, listing.ErrInvalidRequest) || !strings.Contains(err.Error(), "32 hexadecimal digits") {
			t.Errorf("invalid account: %v", err)
		}
	})

	t.Run("b2 lookup, configured endpoint, credentials file and safeguards", func(t *testing.T) {
		var hits atomic.Int32
		var status atomic.Int32
		status.Store(http.StatusOK)
		srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			hits.Add(1)
			if st := int(status.Load()); st != http.StatusOK {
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

		// Anonymous refusal (0 requests).
		hits.Store(0)
		if _, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{Anonymous: true}); !errors.Is(err, listing.ErrInvalidRequest) || hits.Load() != 0 || !strings.Contains(err.Error(), "give --s3-region") {
			t.Errorf("anonymous: hits=%d, err=%v", hits.Load(), err)
		}

		// NoVerifySSL refusal (0 requests).
		if _, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{Profile: "b2prof", CredentialsFile: credsFile, NoVerifySSL: true}); !errors.Is(err, listing.ErrInvalidRequest) || hits.Load() != 0 {
			t.Errorf("NoVerifySSL: hits=%d, err=%v", hits.Load(), err)
		}

		// Non-B2 key is not sent (0 requests, ErrAuth).
		t.Setenv("AWS_ACCESS_KEY_ID", "AKIAIOSFODNN7EXAMPLE")
		t.Setenv("AWS_SECRET_ACCESS_KEY", secret)
		if _, err := source.ResolveAlias(t.Context(), exp.Pending, source.ResolveAliasOptions{}); !errors.Is(err, listing.ErrAuth) || hits.Load() != 0 || strings.Contains(err.Error(), secret) {
			t.Errorf("AWS key: hits=%d, err=%v", hits.Load(), err)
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
