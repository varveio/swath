// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"net/url"
	"regexp"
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

// b2Region is the form of a B2 region's name (us-east-005), which no region
// of Amazon's has (us-east-1).
var b2Region = regexp.MustCompile(`^[a-z]+-[a-z]+-[0-9]{3}$`)

// BackblazeRegion is the region of a B2 S3 endpoint, its host's label before
// the domain; "" when endpoint is no such endpoint.
func BackblazeRegion(endpoint string) string {
	host, ok := strings.CutSuffix(endpointHost(endpoint), ".backblazeb2.com")
	if region := host[strings.LastIndexByte(host, '.')+1:]; ok && b2Region.MatchString(region) {
		return region
	}
	return ""
}

// BackblazeEndpoint is the S3 endpoint of a B2 region; "" when region is not
// of the form of one's name.
func BackblazeEndpoint(region string) string {
	if !b2Region.MatchString(region) {
		return ""
	}
	return "https://s3." + region + ".backblazeb2.com"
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

// r2Account is the form of a Cloudflare account's id.
var r2Account = regexp.MustCompile(`^[0-9a-f]{32}$`)

// CloudflareR2Endpoint is the S3 endpoint of a Cloudflare account's buckets
// that are in no jurisdiction; "" when account is not of the form of an id.
func CloudflareR2Endpoint(account string) string {
	if !r2Account.MatchString(account) {
		return ""
	}
	return "https://" + account + ".r2.cloudflarestorage.com"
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
