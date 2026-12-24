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

// SplitURI is the bucket and key of an s3:// or gs:// URI. Credentials or a
// query in its authority (s3://user:secret@bucket) are refused, never
// echoed, and so is a bucket with a space in it.
func SplitURI(src string) (bucket, key string, err error) {
	scheme, rest, _ := strings.Cut(src, "://")
	bucket, key, _ = strings.Cut(rest, "/")
	switch {
	case bucket == "":
		return "", "", fmt.Errorf("%s: no bucket", src)
	case strings.ContainsAny(bucket, "@?#:"):
		return "", "", fmt.Errorf("%s: not a bucket name; the %s:// URI takes no credentials or query (they come from the environment)", registry.RedactPlace(src), scheme)
	case strings.ContainsFunc(bucket, unicode.IsSpace):
		return "", "", fmt.Errorf("%s: not a bucket name", registry.RedactPlace(src))
	}
	return bucket, key, nil
}
