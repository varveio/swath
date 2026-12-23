// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
)

// TestWrongRegionNamesTheFix: an answer that names the bucket's region
// says which flag to give.
func TestWrongRegionNamesTheFix(t *testing.T) {
	e := &Error{Status: 301, Code: "PermanentRedirect", Region: "eu-west-1", RequestID: "RID"}
	if s := e.Error(); !strings.Contains(s, "(the bucket is in eu-west-1: give --s3-region eu-west-1)") {
		t.Fatal(s)
	}
}

// TestRedirectFromACustomEndpoint: a store's regional endpoint that
// redirects to another region says to change the endpoint, as no signing
// region helps there (Wasabi, 2026-12-23). A refused signing region keeps
// the region's advice alone, and so does AWS's own endpoint, which the
// region selects.
func TestRedirectFromACustomEndpoint(t *testing.T) {
	const endpoint, region = "give that region's --endpoint-url, and --s3-region eu-west-2)", ": give --s3-region eu-west-2)"
	for _, c := range []struct {
		name     string
		status   int
		code     string
		endpoint string
		want     string
	}{
		{"redirect, custom endpoint", 301, "PermanentRedirect", "https://s3.us-east-1.example.com", endpoint},
		{"redirect, AWS", 301, "PermanentRedirect", "", region},
		{"signing region, custom endpoint", 400, "AuthorizationHeaderMalformed", "https://s3.us-east-1.example.com", region},
	} {
		t.Run(c.name, func(t *testing.T) {
			isolate(t, t.TempDir())
			answer := roundTrip(func(r *http.Request) (*http.Response, error) {
				return &http.Response{StatusCode: c.status, Request: r, Header: http.Header{"X-Amz-Bucket-Region": {"eu-west-2"}},
					Body: io.NopCloser(strings.NewReader("<Error><Code>" + c.code + "</Code><RequestId>RID</RequestId></Error>"))}, nil
			})
			cl := newTest(t, Config{Region: "us-east-1", Anonymous: true, Endpoint: c.endpoint, HTTPClient: &http.Client{Transport: answer}})
			_, err := cl.ListObjectsV2(context.Background(), &ListInput{Bucket: "bkt"})
			var e *Error
			if !errors.As(err, &e) || !strings.HasSuffix(strings.TrimSuffix(e.Error(), " (request id RID)"), c.want) {
				t.Fatalf("%v, want the advice %q", err, c.want)
			}
			if strings.Contains(e.Library(), "--") {
				t.Errorf("the library's message names a flag: %s", e.Library())
			}
		})
	}
}

type roundTrip func(*http.Request) (*http.Response, error)

func (f roundTrip) RoundTrip(r *http.Request) (*http.Response, error) { return f(r) }
