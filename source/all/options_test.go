// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package all_test

import (
	"context"
	"errors"
	"net/url"
	"path/filepath"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

// TestCABundle: every provider trusts Options.CABundle: a file that is
// not there fails Open, naming it, where the same options without it open.
func TestCABundle(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("BLOB_READ_WRITE_TOKEN", "vercel_blob_rw_parity_secret")
	for _, address := range []string{"s3://b", "gs://b", "az://account/b", "vercel://store_parity"} {
		opts := source.Options{Anonymous: true, S3: source.S3Options{Region: "us-east-1"}}
		src, err := source.Open(t.Context(), address, opts)
		if err != nil {
			t.Errorf("%s without a bundle: %v", address, err)
			continue
		}
		src.Close()

		opts.CABundle = filepath.Join(t.TempDir(), "nothing.pem")
		src, err = source.Open(t.Context(), address, opts)
		if err == nil {
			src.Close()
		}
		if err == nil || !strings.Contains(err.Error(), "nothing.pem") {
			t.Errorf("%s with a bundle that is not there: %v", address, err)
		}
	}
}

// TestS3AWSEndpoints: S3.FIPS and S3.DualStack choose among AWS's endpoints,
// whatever the environment says, and are refused beside another endpoint.
func TestS3AWSEndpoints(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("AWS_USE_FIPS_ENDPOINT", "true")
	t.Setenv("AWS_USE_DUALSTACK_ENDPOINT", "true")
	for _, tc := range []struct {
		fips, dualStack bool
		want            string
	}{
		{false, false, "archive.s3.us-west-2.amazonaws.com"},
		{true, false, "archive.s3-fips.us-west-2.amazonaws.com"},
		{false, true, "archive.s3.dualstack.us-west-2.amazonaws.com"},
		{true, true, "archive.s3-fips.dualstack.us-west-2.amazonaws.com"},
	} {
		opts := source.Options{Anonymous: true, S3: source.S3Options{Region: "us-west-2", FIPS: tc.fips, DualStack: tc.dualStack}}
		u, err := source.RequestURL(t.Context(), "s3://archive", opts)
		if err != nil || u.Host != tc.want {
			t.Errorf("fips %t, dual-stack %t: %v, %v; want %s", tc.fips, tc.dualStack, u, err, tc.want)
		}
		src, err := source.Open(t.Context(), "s3://archive", opts)
		if err != nil {
			t.Fatal(err)
		}
		u, err = (*live.Source)(src).Store().(interface {
			RequestURL(context.Context) (*url.URL, error)
		}).RequestURL(t.Context())
		src.Close()
		if err != nil || u.Host != tc.want {
			t.Errorf("fips %t, dual-stack %t: opened %v, %v; want %s", tc.fips, tc.dualStack, u, err, tc.want)
		}

		opts.Endpoint = "http://127.0.0.1:1"
		src, err = source.Open(t.Context(), "s3://archive", opts)
		if err == nil {
			src.Close()
		}
		if refused := errors.Is(err, listing.ErrInvalidRequest); refused != (tc.fips || tc.dualStack) {
			t.Errorf("fips %t, dual-stack %t, beside an endpoint: %v", tc.fips, tc.dualStack, err)
		}
	}
}
