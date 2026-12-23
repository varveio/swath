// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"context"
	"fmt"
	"strings"
	"unicode"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"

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

// AWSConfig is the AWS configuration an s3:// SOURCE is read with: region
// ("": the SDK's own, else us-east-1), the shared config profile the
// credentials (and, without region, the region) come from, and more.
func AWSConfig(ctx context.Context, region, profile string, more ...func(*config.LoadOptions) error) (aws.Config, error) {
	var opts []func(*config.LoadOptions) error
	if region != "" {
		opts = append(opts, config.WithRegion(region))
	}
	if profile != "" {
		opts = append(opts, config.WithSharedConfigProfile(profile))
	}
	cfg, err := config.LoadDefaultConfig(ctx, append(opts, more...)...)
	if err != nil {
		return aws.Config{}, fmt.Errorf("S3 configuration: %w", err)
	}
	if cfg.Region == "" {
		cfg.Region = "us-east-1"
	}
	return cfg, nil
}
