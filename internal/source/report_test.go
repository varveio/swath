// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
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
