// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"errors"
	"fmt"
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

// ResolveS3Compat resolves an S3 compatibility mode ("", "auto", "s3", "r2"
// or "b2") against endpoint into the effective store ("s3", "r2" or "b2").
// It refuses unknown modes and modes that contradict a recognized Backblaze
// B2 or Tigris endpoint.
func ResolveS3Compat(compat, endpoint string) (string, error) {
	switch compat {
	case "", "auto":
		switch {
		case CloudflareR2(endpoint):
			return "r2", nil
		case Backblaze(endpoint):
			return "b2", nil
		default:
			return "s3", nil
		}
	case "s3", "r2", "b2":
		if (compat != "b2" && Backblaze(endpoint)) || (compat == "b2" && Tigris(endpoint)) {
			return "", Unsupported(fmt.Errorf("--s3-compat %s is wrong for this endpoint, whose listing it would misread: leave it out", compat))
		}
		return compat, nil
	default:
		return "", fmt.Errorf("s3: unknown store %q (auto, s3, r2 or b2)", compat)
	}
}

// S3CompatConflictOnR2 reports whether store (as resolved by ResolveS3Compat)
// forces a non-R2 compatibility mode onto a recognized Cloudflare R2 endpoint.
// Automatic listing and live refresh refuse that combination because range
// listing can silently miss keys on R2.
func S3CompatConflictOnR2(store, endpoint string) bool {
	return store != "r2" && CloudflareR2(endpoint)
}

// S3SupportsRefresh reports whether an S3 connection with compat and endpoint
// can run automatic live refresh: endpoint (when set) must be a valid HTTP(S)
// URL, compat must resolve cleanly without contradicting the endpoint, and
// compat must not force a non-R2 mode onto a recognized Cloudflare R2 host.
func S3SupportsRefresh(compat, endpoint string) bool {
	if endpoint != "" {
		if _, ok := HTTPURL(endpoint); !ok {
			return false
		}
	}
	store, err := ResolveS3Compat(compat, endpoint)
	return err == nil && !S3CompatConflictOnR2(store, endpoint)
}

// HDFSNameservicePattern is the anchored regular expression a nameservice
// label in an hdfs://NAMESERVICE address must match.
const HDFSNameservicePattern = `^[0-9A-Za-z._:-]+$`

var hdfsNameservice = regexp.MustCompile(HDFSNameservicePattern)

// ValidHDFSNameservice reports whether ns can name a namespace in an
// hdfs://NAMESERVICE address: a label, which Swath never resolves.
func ValidHDFSNameservice(ns string) bool { return hdfsNameservice.MatchString(ns) }

// ParseHDFSNameNode checks raw as a NameNode or HttpFS web origin:
// http(s)://host[:port] without a path, user information, a query or a
// fragment. Default HTTP/HTTPS ports are allowed. Errors never quote raw.
func ParseHDFSNameNode(raw string) (*url.URL, error) {
	const form = "a NameNode's web address, http(s)://host[:port],"
	u, ok := HTTPURL(raw)
	if !ok {
		return nil, Unsupported(errors.New("want " + form + " without user information, a query or a fragment"))
	}
	if strings.Trim(u.Path, "/") != "" {
		return nil, Unsupported(errors.New("want " + form + " without a path"))
	}
	return &url.URL{Scheme: u.Scheme, Host: u.Host}, nil
}
