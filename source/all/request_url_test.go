// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package all_test

import (
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"

	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/reader/listing"

	"github.com/varveio/swath/source"
	_ "github.com/varveio/swath/source/all"
)

func TestRequestURL(t *testing.T) {
	for _, tc := range []struct {
		name, address, region, endpoint string
		pathStyle                       bool
		want                            string
	}{
		{"virtual hosted", "s3://archive", "us-east1", "", false, "https://archive.s3.us-east1.amazonaws.com"},
		{"path style", "s3://archive", "us-east1", "", true, "https://s3.us-east1.amazonaws.com"},
		{"FIPS alias", "s3://archive", "fips-us-west-2", "", true, "https://s3-fips.us-west-2.amazonaws.com"},
		{"global alias", "s3://archive", "aws-global", "", true, "https://s3.amazonaws.com"},
		{"China partition", "s3://archive", "cn-north-1", "", true, "https://s3.cn-north-1.amazonaws.com.cn"},
		{"custom virtual hosted", "s3://archive", "lab", "https://objects.example:9443/api", false, "https://archive.objects.example:9443"},
		{"custom path style", "s3://archive", "lab", "https://objects.example:9443/api", true, "https://objects.example:9443"},
		{"dotted bucket", "s3://my.archive", "lab", "https://objects.example", false, "https://objects.example"},
		{"IP endpoint", "s3://archive", "lab", "http://127.0.0.1:9000", false, "http://127.0.0.1:9000"},
		{"GCS", "gs://archive", "", "", false, "https://storage.googleapis.com"},
		{"GCS emulator", "gs://archive", "", "http://localhost:8080/storage/v1/", false, "http://localhost:8080"},
		{"Azure", "az://media/archive", "", "", false, "https://media.blob.core.windows.net"},
		{"Azure emulator", "az://media/archive", "", "http://127.0.0.1:10000", false, "http://127.0.0.1:10000"},
		{"Vercel Blob", "vercel://store_AbC123", "", "", false, "https://vercel.com"},
		{"Vercel Blob, another provider's endpoint", "vercel://store_AbC123", "", "http://127.0.0.1:10000", false, "https://vercel.com"},
	} {
		t.Run(tc.name, func(t *testing.T) {
			u, err := source.RequestURL(t.Context(), tc.address, source.Options{Endpoint: tc.endpoint, S3: source.S3Options{Region: tc.region, PathStyle: tc.pathStyle}})
			if err != nil {
				t.Fatal(err)
			}
			if got := u.Scheme + "://" + u.Host; got != tc.want {
				t.Errorf("RequestURL origin = %q, want %q", got, tc.want)
			}
		})
	}
}

func TestRequestURLReadsLocalRegionOnly(t *testing.T) {
	s3test.NoCredentials(t)
	profile := filepath.Join(t.TempDir(), "config")
	if err := os.WriteFile(profile, []byte("[profile example]\nregion = eu-west-2\n"), 0600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("AWS_CONFIG_FILE", profile)
	t.Setenv("AWS_REGION", "")
	t.Setenv("AWS_DEFAULT_REGION", "")
	t.Setenv("AWS_DEFAULTS_MODE", "auto")
	t.Setenv("AWS_EC2_METADATA_DISABLED", "false")
	t.Setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT_MODE", "")
	var requests atomic.Int64
	metadata := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		requests.Add(1)
		if r.Method == http.MethodPut {
			_, _ = w.Write([]byte("fixture-token"))
		} else {
			_, _ = w.Write([]byte(`{"region":"us-west-2"}`))
		}
	}))
	defer metadata.Close()
	t.Setenv("AWS_EC2_METADATA_SERVICE_ENDPOINT", metadata.URL)
	t.Setenv("AWS_ACCESS_KEY_ID", "half a pair") // which fails a signed listing: no credential is looked up here

	u, err := source.RequestURL(t.Context(), "s3://archive", source.Options{S3: source.S3Options{Profile: "example"}})
	if err != nil {
		t.Fatal(err)
	}
	if n := requests.Load(); n != 0 {
		t.Errorf("RequestURL made %d EC2 metadata requests, want 0", n)
	}
	if got := u.Hostname(); got != "archive.s3.eu-west-2.amazonaws.com" {
		t.Errorf("RequestURL hostname = %q, want archive.s3.eu-west-2.amazonaws.com", got)
	}

	// A profile that is not there fails a signed request's URL alone.
	t.Setenv("AWS_PROFILE", "nosuch")
	if u, err := source.RequestURL(t.Context(), "s3://archive", source.Options{}); !errors.Is(err, listing.ErrAuth) {
		t.Errorf("RequestURL with a missing profile = %v, %v, want ErrAuth", u, err)
	}
	if u, err := source.RequestURL(t.Context(), "s3://archive", source.Options{Anonymous: true}); err != nil || u.Hostname() != "archive.s3.us-east-1.amazonaws.com" {
		t.Errorf("anonymous RequestURL with a missing profile = %v, %v", u, err)
	}
}

func TestRequestURLRejectsInvalidSettings(t *testing.T) {
	for _, tc := range []struct {
		address, endpoint string
		want              error
	}{
		{"gs://bad\x00bucket", "", listing.ErrInvalidRequest},
		{"az://media/bad\x00container", "", listing.ErrInvalidRequest},
		{"az://media/archive", "ftp://example.com", listing.ErrUnsupported},
	} {
		_, err := source.RequestURL(t.Context(), tc.address, source.Options{Endpoint: tc.endpoint})
		if !errors.Is(err, tc.want) {
			t.Errorf("RequestURL(%q, %q) error = %v, want %v", tc.address, tc.endpoint, err, tc.want)
		}
	}
}

func TestAddressRejectsUserInfo(t *testing.T) {
	s3test.NoCredentials(t)
	opts := source.Options{Anonymous: true, S3: source.S3Options{Region: "us-east-1", PathStyle: true}}
	for _, address := range []string{"s3://user:SAMPLESECRET@archive", "az://user:SAMPLESECRET@media/archive"} {
		t.Run(strings.SplitN(address, ":", 2)[0], func(t *testing.T) {
			u, err := source.RequestURL(t.Context(), address, opts)
			if u != nil || !errors.Is(err, listing.ErrInvalidRequest) {
				t.Errorf("RequestURL returned URL = %t, invalid request = %t, want false, true", u != nil, errors.Is(err, listing.ErrInvalidRequest))
			}
			if err != nil && strings.Contains(err.Error(), "SAMPLESECRET") {
				t.Error("RequestURL error contains the fixture password")
			}
			src, err := source.Open(t.Context(), address, opts)
			if src != nil {
				src.Close()
			}
			if src != nil || !errors.Is(err, listing.ErrInvalidRequest) {
				t.Errorf("Open returned source = %t, invalid request = %t, want false, true", src != nil, errors.Is(err, listing.ErrInvalidRequest))
			}
			if err != nil && strings.Contains(err.Error(), "SAMPLESECRET") {
				t.Error("Open error contains the fixture password")
			}
		})
	}
}
