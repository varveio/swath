// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import "testing"

// TestByteExact: the folder walk takes a bucket's prefixes as byte-exact
// (no Unicode alias check before a resume's last key) on Amazon S3 alone:
// no endpoint, or an AWS one, taken as S3. An S3-compatible endpoint, an
// R2 or B2 endpoint whatever --s3-compat says, a store named r2 or b2, and
// a supplied client that names no route stay conservative.
func TestByteExact(t *testing.T) {
	for _, tc := range []struct {
		name   string
		opt    Options
		route  string
		client bool
		want   bool
	}{
		{"no endpoint", Options{}, "", false, true},
		{"AWS regional", Options{Endpoint: "https://s3.eu-west-1.amazonaws.com"}, "", false, true},
		{"AWS China", Options{Endpoint: "https://s3.cn-north-1.amazonaws.com.cn"}, "", false, true},
		{"AWS, named s3", Options{Endpoint: "https://s3.us-east-1.amazonaws.com", Compat: CompatS3}, "", false, true},
		{"AWS host, named r2", Options{Endpoint: "https://s3.us-east-1.amazonaws.com", Compat: CompatR2}, "", false, false},
		{"no endpoint, named b2", Options{Compat: CompatB2}, "", false, false},
		{"R2", Options{Endpoint: "https://acct.r2.cloudflarestorage.com"}, "", false, false},
		{"R2, named s3", Options{Endpoint: "https://acct.r2.cloudflarestorage.com", Compat: CompatS3}, "", false, false},
		{"B2, named s3", Options{Endpoint: "https://s3.us-west-004.backblazeb2.com", Compat: CompatS3}, "", false, false},
		{"MinIO", Options{Endpoint: "http://127.0.0.1:9000"}, "", false, false},
		{"lookalike host", Options{Endpoint: "https://amazonaws.com.example.org"}, "", false, false},
		{"client, no route", Options{}, "", true, false},
		{"client routed to AWS", Options{}, "https://bkt.s3.us-east-1.amazonaws.com", true, true},
		{"client routed to R2", Options{}, "https://acct.r2.cloudflarestorage.com/bkt", true, false},
	} {
		p := &Provider{opt: tc.opt, route: tc.route}
		if tc.client {
			p.opt.Client = &routeStub{route: tc.route}
		}
		if got := byteExact(p); got != tc.want {
			t.Errorf("%s: byteExact %v, want %v", tc.name, got, tc.want)
		}
	}
}

// routeStub is a supplied client that names route as its route ("" names
// none).
type routeStub struct {
	pagedVersions
	route string
}

func (r *routeStub) Route(string) string { return r.route }
