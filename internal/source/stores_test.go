// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"errors"
	"strings"
	"testing"
)

func TestBackblaze(t *testing.T) {
	for ep, want := range map[string]bool{
		"https://s3.us-east-005.backblazeb2.com":        true,
		"https://s3.eu-central-003.backblazeb2.com/":    true,
		"https://bucket.s3.us-west-004.backblazeb2.com": true,
		"s3.us-west-002.backblazeb2.com":                true,
		"HTTPS://S3.US-EAST-005.BACKBLAZEB2.COM.":       true,
		"":                                    false,
		"https://backblazeb2.com.example.com": false,
		"https://s3.amazonaws.com":            false,
		"https://ACCOUNT.r2.cloudflarestorage.com":      false,
		"http://127.0.0.1:9000/?host=x.backblazeb2.com": false,
		"https://notbackblazeb2.com":                    false,
	} {
		if got := Backblaze(ep); got != want {
			t.Errorf("%q: %v, want %v", ep, got, want)
		}
	}
}

func TestTigris(t *testing.T) {
	for ep, want := range map[string]bool{
		TigrisEndpoint:                       true,
		"https://T3.storage.dev./":           true,
		"https://bucket.t3.storage.dev":      true,
		"https://fly.storage.tigris.dev":     true,
		"":                                   false,
		"https://nott3.storage.dev":          false,
		"https://t3.storage.dev.example.com": false,
		"https://s3.amazonaws.com":           false,
	} {
		if got := Tigris(ep); got != want {
			t.Errorf("%q: %v, want %v", ep, got, want)
		}
	}
}

func TestBackblazeRegion(t *testing.T) {
	for ep, want := range map[string]string{
		"https://s3.us-east-005.backblazeb2.com":            "us-east-005",
		"https://bucket.s3.eu-central-003.backblazeb2.com/": "eu-central-003",
		"https://f005.backblazeb2.com":                      "",
		"https://s3.us-east-005.example.com":                "",
		"https://s3.us-east-1.amazonaws.com":                "",
		"":                                                  "",
	} {
		if got := BackblazeRegion(ep); got != want {
			t.Errorf("%q: %q, want %q", ep, got, want)
		}
	}
	for region, want := range map[string]string{
		"us-east-005": "https://s3.us-east-005.backblazeb2.com",
		"us-east-1":   "", "x@evil.example/us-east-005": "", "": "",
	} {
		if got := BackblazeEndpoint(region); got != want {
			t.Errorf("%q: %q, want %q", region, got, want)
		}
	}
}

func TestCloudflareR2Endpoint(t *testing.T) {
	const id = "0123456789abcdef0123456789abcdef"
	for account, want := range map[string]string{
		id: "https://" + id + ".r2.cloudflarestorage.com", id + "/": "", "evil.example/" + id: "", "my-account": "", "": "",
	} {
		if got := CloudflareR2Endpoint(account); got != want {
			t.Errorf("%q: %q, want %q", account, got, want)
		}
	}
}

func TestS3SupportsRefresh(t *testing.T) {
	const (
		r2     = "https://0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com"
		b2     = "https://s3.us-east-005.backblazeb2.com"
		tigris = TigrisEndpoint
	)
	for _, tc := range []struct {
		compat, endpoint string
		want             bool
	}{
		{"", "", true},
		{"auto", r2, true},
		{"r2", r2, true},
		{"r2", "https://r2-proxy.example.com", true},
		{"s3", r2, false},
		{"b2", r2, false},
		{"auto", b2, true},
		{"b2", b2, true},
		{"s3", b2, false},
		{"r2", b2, false},
		{"auto", tigris, true},
		{"b2", tigris, false},
		{"bogus", "", false},
		{"", "0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com", false},
	} {
		if got := S3SupportsRefresh(tc.compat, tc.endpoint); got != tc.want {
			t.Errorf("S3SupportsRefresh(%q, %q) = %t, want %t", tc.compat, tc.endpoint, got, tc.want)
		}
	}
}

func TestHDFSValidation(t *testing.T) {
	for ns, want := range map[string]bool{
		"analytics":        true,
		"ns-1.prod_0:8020": true,
		"":                 false,
		"bad name":         false,
		"ns/sub":           false,
		"ns!":              false,
	} {
		if got := ValidHDFSNameservice(ns); got != want {
			t.Errorf("ValidHDFSNameservice(%q) = %t, want %t", ns, got, want)
		}
	}

	for _, good := range []string{"http://nn1.example:9870", "https://nn1.example", "https://nn1.example:9871/"} {
		u, err := ParseHDFSNameNode(good)
		if err != nil || u.Path != "" {
			t.Errorf("ParseHDFSNameNode(%q) = (%v, %v), want origin without path", good, u, err)
		}
	}
	const secret = "SAMPLESECRET"
	for _, bad := range []string{
		"",
		"nn1.example:9870",
		"ftp://nn1.example:9870",
		"https://nn1.example:9871/webhdfs/v1",
		"https://user:" + secret + "@nn1.example:9871",
		"https://nn1.example:9871/?delegation=" + secret,
	} {
		_, err := ParseHDFSNameNode(bad)
		if !errors.Is(err, ErrUnsupported) || strings.Contains(err.Error(), secret) {
			t.Errorf("ParseHDFSNameNode(%q) = %v, want ErrUnsupported without secret", bad, err)
		}
	}
}
