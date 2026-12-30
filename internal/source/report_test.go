// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"errors"
	"strconv"
	"strings"
	"testing"
)

// TestBucketAddress: a bucket's address is read and shown one way, whoever
// reads it: the scheme in any case, the key as it is, and only what can name a
// bucket before the first slash; anything else there may be a credential, and
// is hidden.
func TestBucketAddress(t *testing.T) {
	for _, c := range []struct {
		uri, scheme, bucket, key string
	}{
		{"s3://reports/100%/manifest.json", "s3", "reports", "100%/manifest.json"},
		{"s3://reports/a%2Bb/manifest.json", "s3", "reports", "a%2Bb/manifest.json"},
		{"s3://reports/a?b/m.json", "s3", "reports", "a?b/m.json"},
		{"s3://reports/a#b\nc", "s3", "reports", "a#b\nc"},
		{"s3://reports//x", "s3", "reports", "/x"},
		{"S3://reports", "s3", "reports", ""},
		{"s3://My_Bkt/p", "s3", "My_Bkt", "p"},
		{"s3://arn:aws:s3:us-west-2:123456789012:accesspoint:mine/p", "s3", "arn:aws:s3:us-west-2:123456789012:accesspoint:mine", "p"},
		{"s3://tenant:bkt/p/", "s3", "tenant:bkt", "p/"}, // a bucket of a Ceph RGW's tenant
		{"s3://tenant:123456/p", "s3", "tenant:123456", "p"},
		{"s3://b/what?x=1&signature", "s3", "b", "what?x=1&signature"},
		{"gs://my-bkt/100%/p", "gs", "my-bkt", "100%/p"},
		{"Gs://b/p?q", "gs", "b", "p?q"},
	} {
		b, k, err := ParseBucketURI(c.uri, c.scheme)
		if err != nil || b != c.bucket || k != c.key {
			t.Errorf("%q: %q, %q, %v; want %q, %q", c.uri, b, k, err, c.bucket, c.key)
		}
		if err := AcceptTenant(b, "http://rgw:8000"); err != nil {
			t.Errorf("%q: %v", c.uri, err)
		}
		if got := RedactRoot(c.uri); got != c.uri {
			t.Errorf("%q shown as %q", c.uri, got)
		}
	}
	for _, c := range []struct{ uri, scheme, shown string }{
		{"s3://user:SECRET@reports/m.json", "s3", "s3://[redacted]"},
		{"s3://user:SECRET:x/m.json", "s3", "s3://[redacted]"},
		{"s3://AKIAIOSFODNN7EXAMPLE:SECRET/m.json", "s3", "s3://[redacted]"},
		{"gs://tenant:SECRET/m.json", "gs", "gs://[redacted]"},
		{"s3://:SECRET/m.json", "s3", "s3://[redacted]"},
		{"s3://b:/m.json", "s3", "s3://[redacted]"},
		{"s3://b:9/m.json", "s3", "s3://[redacted]"},
		{"s3://reports:443/m.json", "s3", "s3://[redacted]"},
		{"S3://reports:443/m.json", "s3", "S3://[redacted]"},
		{"s3://reports?sig=SECRET/x", "s3", "s3://[redacted]"},
		{"gs://my-bkt#SECRET", "gs", "gs://[redacted]"},
		{"gs://My-bkt/x", "gs", "gs://My-bkt/x"},
		{"s3://bkt\x00SECRET", "s3", "s3://[redacted]"},
		{"s3://bad bucket/x", "s3", "s3://bad bucket/x"},
		{"s3:///x", "s3", "s3:///x"},
		{"s3://../x", "s3", "s3://../x"},
		{"s3://", "s3", "s3://"},
		{"gs://b/x", "s3", "gs://b/x"},
		{"reports/x", "s3", "reports/x"},
	} {
		if _, _, err := ParseBucketURI(c.uri, c.scheme); err == nil || strings.Contains(err.Error(), "SECRET") {
			t.Errorf("%q: %v, want it refused", c.uri, err)
		}
		if _, _, err := ParseBucketURL(c.uri, c.scheme); err == nil || !strings.Contains(err.Error(), strconv.Quote(c.shown)) {
			t.Errorf("%q: %v, want it refused as %q", c.uri, err, c.shown)
		}
	}
	// A signed URL's query is of the key for a program, which has the key's own
	// bytes, is shown by none, and is refused for one object.
	for _, c := range []struct{ uri, scheme, shown string }{
		{"s3://reports/p?X-Amz-Signature=SECRET", "s3", "s3://reports/p?[redacted]"},
		{"S3://reports/p?list-type=2&x%2Damz-credential=SECRET", "s3", "S3://reports/p?[redacted]"},
		{"s3://reports/a?b?AWSAccessKeyId=a&Expires=1&Signature=SECRET", "s3", "s3://reports/a?[redacted]"},
		{"gs://b/p?GoogleAccessId=a&Expires=1&Signature=SECRET", "gs", "gs://b/p?[redacted]"},
		{"gs://b/p?X-Goog-Algorithm=a&X-Goog-Signature=SECRET", "gs", "gs://b/p?[redacted]"},
		{"s3://b/p?sig=SECRET", "s3", "s3://b/p?[redacted]"},
	} {
		if _, key, err := ParseBucketURI(c.uri, c.scheme); err != nil || !strings.HasSuffix(c.uri, "/"+key) {
			t.Errorf("%q: %q, %v; want the key as it is", c.uri, key, err)
		}
		if got := RedactRoot(c.uri); got != c.shown {
			t.Errorf("%q shown as %q, want %q", c.uri, got, c.shown)
		}
		if _, _, err := ParseObjectURL(c.uri, c.scheme); err == nil || strings.Contains(err.Error(), "SECRET") {
			t.Errorf("%q: %v, want it refused", c.uri, err)
		}
	}
	// The address of one object may be a signed URL, whose query is a secret.
	for u, shown := range map[string]string{
		"s3://reports/m.json?X-Amz-Signature=SECRET": "s3://reports/m.json?[redacted]",
		"s3://reports/m.json#SECRET":                 "s3://reports/m.json#[redacted]",
		"s3://reports/bad\nkey":                      "s3://reports/bad\nkey",
		"s3://user:SECRET@reports/m.json?x":          "s3://[redacted]",
	} {
		if _, _, err := ParseObjectURI(u, "s3"); err == nil || strings.Contains(err.Error(), "SECRET") {
			t.Errorf("%q: %v, want it refused", u, err)
		}
		if _, _, err := ParseObjectURL(u, "s3"); err == nil || !strings.Contains(err.Error(), strconv.Quote(shown)) {
			t.Errorf("%q: %v, want it refused as %q", u, err, shown)
		}
	}
	// A host has a port.
	for _, u := range []string{"hdfs://nn:8020/x", "https://example.org:8443/x"} {
		if got := RedactRoot(u); got != u {
			t.Errorf("%q shown as %q", u, got)
		}
	}
}

// TestTenantBucket: NAME:SECRET is no bucket. TENANT:BUCKET is one, and shown,
// only as Ceph and S3 name the two, on the endpoint of another store than
// Amazon's, and with no @ after it.
func TestTenantBucket(t *testing.T) {
	const rgw = "https://rgw.example:8000"
	for _, c := range []struct{ bucket, endpoint string }{
		{"t1:logs", ""}, {"t1:logs", "https://s3.eu-west-1.amazonaws.com"}, {"t1:logs", "https://S3.amazonaws.com.cn"},
		{"t1:SECRET", rgw}, {"t1:s3cr3T", rgw}, {"t1:se_cret", rgw}, {"t1:ab", rgw}, {"t1:" + strings.Repeat("a", 64), rgw}, {"t1:-ab", rgw},
		{"t1:443", rgw}, {"t1:8443", rgw}, {"t1:", rgw}, {":logs", rgw}, {"my-tenant:logs", rgw}, {"a.b:logs", rgw}, {"a:b:logs", rgw},
		{strings.Repeat("a", 65) + ":logs", rgw}, {"AKIAIOSFODNN7EXAMPLE:logs", rgw}, {"0555B35654AD1656D804:logs", rgw},
	} {
		if err := AcceptTenant(c.bucket, c.endpoint); !errors.Is(err, ErrTenant) || strings.Contains(err.Error(), c.bucket) {
			t.Errorf("%s at %q: %v, want it refused", c.bucket, c.endpoint, err)
		}
		if root := "s3://" + c.bucket + "/p"; RedactRoot(root) != "s3://[redacted]" {
			t.Errorf("%s shown as %s", root, RedactRoot(root))
		}
	}
	for _, bucket := range []string{"t1:logs", "Tenant_1:my.logs-2026", "arn:aws:s3:us-west-2:123456789012:accesspoint:mine", "logs"} {
		if err := AcceptTenant(bucket, rgw); err != nil {
			t.Errorf("%s: %v", bucket, err)
		}
		if root := "s3://" + bucket + "/p/a?b#c"; RedactRoot(root) != root {
			t.Errorf("%s shown as %s", root, RedactRoot(root))
		}
	}
	for _, key := range []string{"S@b/p", "S%40b/p", "x/S%2540b"} { // t1:logs/S was the secret
		if shown := RedactRoot("s3://t1:logs/" + key); shown != "s3://[redacted]" {
			t.Errorf("shown as %s", shown)
		}
		if _, _, err := ParseObjectURI("s3://t1:logs/"+key, "s3"); !errors.Is(err, ErrTenant) {
			t.Errorf("%s: %v, want it refused", key, err)
		}
	}
	if err := AcceptTenant("t1:logs", ""); err == nil || RedactRoot("s3://t1:logs/p") != "s3://[redacted]" {
		t.Errorf("without its endpoint: %v, shown as %s", err, RedactRoot("s3://t1:logs/p"))
	}
}

// TestSignedQuery: where the query of a signed URL starts, in each of the ways
// it is written, and what is a key's own.
func TestSignedQuery(t *testing.T) {
	params := []string{"X-Amz-Signature", "x-amz-credential", "X-Amz-Security-Token", "X-Goog-Signature", "AWSAccessKeyId", "GoogleAccessId", "Key-Pair-Id", "Signature", "sig", "token",
		"se", "sp", "sv", "sr"}
	for _, p := range params {
		for _, q := range []string{"?" + p + "=S", "#" + p + "=S", "?x=1&" + p + "=S", "?x#" + p + "=S", "?a?" + p + "=S", "%3F" + p + "=S", "%3f" + p + "%3DS", "%23" + p + "=S",
			"%253F" + p + "%253DS", "?x=1%26" + p + "=S", "?" + strings.Replace(p, "i", "%69", 1) + "=S", "%3Fx%3D1%26" + p + "%3DS"} {
			for _, before := range []string{"s3://b/p", "s3://b", "s3:/b/100%/", "dir/x.parquet"} {
				if at := SignedQuery(before + q); at != len(before) {
					t.Errorf("%s%s: %d, want %d", before, q, at, len(before))
				}
			}
		}
	}
	for _, key := range []string{"s3://b/a?b", "s3://b/a?b=1", "s3://b/what?signature", "s3://b/a#b", "s3://b/sig=1", "s3://b/x-amz-signature/", "s3://b/a?design=1", "s3://b/a?tokens=1", "s3://b/100%", "s3://b/%3F%23"} {
		if at := SignedQuery(key); at >= 0 {
			t.Errorf("%s: %d, want none", key, at)
		}
	}
	for in, want := range map[string]string{
		"s3://u%3AS%40b/p": "s3://[redacted]", "S3://u%253AS%2540b/p": "S3://[redacted]", "gs://S%40b": "gs://[redacted]", "s3:///u:S@b/p": "s3://[redacted]", "s3:////S@b/p": "s3://[redacted]",
		"s3://b%3FS/p": "s3://[redacted]", "hdfs://u%3AS%40nn/p": "hdfs://[redacted]", "hdfs://u:S/p": "hdfs://[redacted]", "https://u:S/x@h/b": "https://[redacted]",
		"s3://b/p%3FX-Amz-Signature=S": "s3://b/p%3F[redacted]", "s3://b/p#token=S": "s3://b/p#[redacted]", "hdfs://nn/p?delegation=S": "hdfs://nn/p?[redacted]",
		"az://a/c/p#sig=S": "az://a/c/p#[redacted]", "az://a/c/p%3Fsig=S": "az://a/c/p%3F[redacted]",
		"hdfs://nn:8020/p": "hdfs://nn:8020/p", "https://[::1]:80/b": "https://[::1]:80/b", "bq://example.com:logs.d": "bq://example.com:logs.d", "file:///a:b/c": "file:///a:b/c",
	} {
		if got := RedactRoot(in); got != want {
			t.Errorf("%s shown as %s, want %s", in, got, want)
		}
	}
}
