// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"net/url"
	"strings"
)

// Backblaze reports whether endpoint is Backblaze B2's S3-compatible API
// (s3.REGION.backblazeb2.com, or a bucket's virtual host under it). B2
// differs from S3 where swath must know it: its ListObjectVersions pages
// (internal/source/s3, b2.go), and writes, which take no condition, so a
// dataset cannot be committed there (internal/inventory).
func Backblaze(endpoint string) bool {
	return strings.HasSuffix(endpointHost(endpoint), ".backblazeb2.com")
}

// CloudflareR2 reports whether endpoint is a Cloudflare R2 S3 endpoint
// (ACCOUNT.r2.cloudflarestorage.com, or a jurisdiction's
// ACCOUNT.eu.r2.cloudflarestorage.com). R2 does not list keys in byte
// order, and its start-after seeks in its own order, so a listing by key
// ranges can miss keys there without an error (internal/source/s3,
// listing.go).
func CloudflareR2(endpoint string) bool {
	return strings.HasSuffix(endpointHost(endpoint), ".r2.cloudflarestorage.com")
}

// TigrisEndpoint is Tigris's one global S3 endpoint, whichever regions
// hold a bucket.
const TigrisEndpoint = "https://t3.storage.dev"

// Tigris reports whether endpoint is Tigris's S3 API (t3.storage.dev, the
// older fly.storage.tigris.dev, or a bucket's virtual host under either).
// It takes keys of its own only (internal/source/s3/client, auth.go).
func Tigris(endpoint string) bool {
	h := "." + endpointHost(endpoint)
	return strings.HasSuffix(h, ".t3.storage.dev") || strings.HasSuffix(h, ".storage.tigris.dev")
}

// AWS reports whether endpoint is an Amazon S3 endpoint
// (*.amazonaws.com, or *.amazonaws.com.cn in the China regions). Amazon
// S3 orders, matches and groups keys and prefixes by their UTF-8 bytes,
// as its object-key documentation states, so two spellings of a name are
// two names there.
func AWS(endpoint string) bool {
	h := endpointHost(endpoint)
	return strings.HasSuffix(h, ".amazonaws.com") || strings.HasSuffix(h, ".amazonaws.com.cn")
}

// endpointHost is endpoint's host name in lower case, without a trailing
// dot: a URL's, or endpoint itself when it is a bare host. No request is
// made.
func endpointHost(endpoint string) string {
	host := endpoint
	if u, err := url.Parse(endpoint); err == nil && u.Host != "" {
		host = u.Hostname()
	}
	return strings.TrimSuffix(strings.ToLower(host), ".")
}
