// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import "testing"

func TestParseBucketURIAndRedactPercent(t *testing.T) {
	// Literal '%' in S3 and GCS object keys must be preserved.
	for _, tc := range []struct {
		uri, scheme, wantBucket, wantKey string
	}{
		{"s3://reports/100%/manifest.json", "s3", "reports", "100%/manifest.json"},
		{"gs://my-bkt/100%/p", "gs", "my-bkt", "100%/p"},
		{"s3://reports/a%2Bb/manifest.json", "s3", "reports", "a%2Bb/manifest.json"},
	} {
		b, k, err := ParseBucketURI(tc.uri, tc.scheme)
		if err != nil || b != tc.wantBucket || k != tc.wantKey {
			t.Errorf("ParseBucketURI(%q, %q) = (%q, %q, %v), want (%q, %q, nil)", tc.uri, tc.scheme, b, k, err, tc.wantBucket, tc.wantKey)
		}
		if got := RedactURI(tc.uri); got != tc.uri {
			t.Errorf("RedactURI(%q) = %q, want preserved", tc.uri, got)
		}
	}

	// Credentials, ports, queries, fragments, and control chars must still be rejected and redacted.
	for _, tc := range []struct {
		uri, scheme, wantRedacted string
	}{
		{"s3://user:SECRET@reports/100%/m.json", "s3", "s3://[redacted]"},
		{"s3://reports:443/100%/m.json", "s3", "s3://[redacted]"},
		{"s3://reports/100%/m.json?sig=SECRET", "s3", "s3://[redacted]"},
		{"gs://my-bkt/100%/p#SECRET", "gs", "gs://[redacted]"},
		{"s3://reports/bad\nkey", "s3", "s3://[redacted]"},
	} {
		if _, _, err := ParseBucketURI(tc.uri, tc.scheme); err == nil {
			t.Errorf("ParseBucketURI(%q, %q) succeeded, want error", tc.uri, tc.scheme)
		}
		if got := RedactURI(tc.uri); got != tc.wantRedacted {
			t.Errorf("RedactURI(%q) = %q, want %q", tc.uri, got, tc.wantRedacted)
		}
	}
}
