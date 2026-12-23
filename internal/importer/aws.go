// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"fmt"
	"strings"
	"unicode"

	"github.com/varveio/swath/internal/registry"
)

// IsS3 reports whether src is an s3:// URI.
func IsS3(src string) bool { return strings.HasPrefix(src, "s3://") }

// SplitS3 is an s3:// URI's bucket and key. Credentials or a query in its
// authority (s3://user:secret@bucket) are refused, never echoed, and so
// is a bucket with a space in it.
func SplitS3(src string) (bucket, key string, err error) {
	rest := strings.TrimPrefix(src, "s3://")
	bucket, key, _ = strings.Cut(rest, "/")
	switch {
	case bucket == "":
		return "", "", fmt.Errorf("%s: no bucket", src)
	case strings.ContainsAny(bucket, "@?#:"):
		return "", "", fmt.Errorf("%s: not a bucket name; the s3:// SOURCE takes no credentials or query (they come from the environment)", registry.RedactPlace(src))
	case strings.ContainsFunc(bucket, unicode.IsSpace):
		return "", "", fmt.Errorf("%s: not a bucket name", registry.RedactPlace(src))
	}
	return bucket, key, nil
}
