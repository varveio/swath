// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package s3 opens an Amazon S3 bucket, or a bucket of an S3-compatible
// store, as a live source.Source.
//
// The API is experimental: it may change in any release.
package s3

import (
	"context"
	"fmt"
	"net/url"
	"strings"

	"github.com/varveio/swath/internal/live"
	sourcetrust "github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	s3source "github.com/varveio/swath/internal/source/s3"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

// Options configure an S3 source. The zero value reaches AWS's own
// service with the credentials, profile and region the environment
// resolves, as the AWS CLI does. With an IAM Identity Center (SSO)
// profile the AWS SDK may refresh its token cache on disk
// (~/.aws/sso/cache), as the AWS CLI does.
type Options struct {
	// Region is the bucket's region, which requests are signed for. Empty
	// takes AWS_REGION, AWS_DEFAULT_REGION or the profile's, else
	// us-east-1. A bucket in another region fails a call with
	// listing.ErrInvalidRequest, its message naming the bucket's region.
	Region string
	// Endpoint is an S3-compatible store's URL, http(s)://host[:port][/path],
	// without user information, a query or a fragment. Empty is AWS's own.
	Endpoint string
	// PathStyle addresses the bucket in the URL's path
	// (https://host/bucket) instead of its host name
	// (https://bucket.host), as many S3-compatible stores need. It is
	// never inferred from the endpoint.
	PathStyle bool
	// Profile is the shared configuration's profile. Empty takes
	// AWS_PROFILE, else the default profile.
	Profile string
	// CredentialsFile replaces the shared credentials file
	// (AWS_SHARED_CREDENTIALS_FILE, else ~/.aws/credentials).
	CredentialsFile string
	// Anonymous sends every request unsigned, whatever credentials the
	// environment holds: a public bucket's. No credential is read. Without
	// Profile and CredentialsFile, the region of the environment's profile is
	// taken from the shared config file alone, and a profile or a file that is
	// missing or broken fails nothing.
	Anonymous bool
	// MaxRequests bounds the requests in flight at once across every call
	// on the source, through an adaptive limiter that lowers the bound
	// while the service throttles and raises it back. Zero sets no bound.
	MaxRequests int
	// RequestRate caps the requests the source sends per second, retries
	// included. Zero sets no cap.
	RequestRate float64
	// Compat is the S3-compatible store the bucket is on. The zero value
	// is CompatAuto, which tells it by the endpoint's host name. A store
	// that does not list keys in byte order, CompatR2, has its levels
	// paged sorted and is walked folder by folder; any other is paged as
	// the store answers and walked by key ranges. Give CompatR2 for
	// Cloudflare R2 behind another host name. CompatS3 or CompatB2 on an
	// R2 host fails a walk with listing.ErrUnsupported: walked by key
	// ranges, R2's order can miss keys without an error.
	Compat Compat
	// RequesterPays accepts the request charges of a requester-pays
	// bucket, which refuses every request without it.
	RequesterPays bool
	// FIPS and DualStack select AWS's FIPS and dual-stack (IPv6)
	// endpoints. AWS_USE_FIPS_ENDPOINT and AWS_USE_DUALSTACK_ENDPOINT are
	// not read. Either with Endpoint is listing.ErrInvalidRequest: they
	// select among AWS's own.
	FIPS, DualStack bool
	// CABundle is a PEM file of certificates trusted besides the system's. A file
	// that cannot be read, or holds no certificate, fails Open.
	// Empty takes AWS_CA_BUNDLE.
	CABundle string
}

// Compat is the S3-compatible store a bucket is on, and so which of its
// differences from S3 a source allows for (Options.Compat).
type Compat string

const (
	// CompatAuto decides by the endpoint's host name:
	// *.r2.cloudflarestorage.com is CompatR2, *.backblazeb2.com is
	// CompatB2, and any other is CompatS3.
	CompatAuto Compat = "auto"
	// CompatS3 allows for no difference: the store answers as S3 does.
	CompatS3 Compat = "s3"
	// CompatR2 is Cloudflare R2, which does not list keys in byte order.
	CompatR2 Compat = "r2"
	// CompatB2 is Backblaze B2, whose differences a walk allows for as
	// the command does (--s3-compat b2).
	CompatB2 Compat = "b2"
)

// Open opens bucket as a live source. It builds the source's client,
// which may load credentials, and lists nothing: a bucket that is not
// there, or that the credentials may not read, fails the first call, not
// Open. An endpoint of the wrong form and an S3 directory bucket, which
// lists in no byte order, are listing.ErrUnsupported. The caller closes the
// source.
//
// Page and Walk need s3:ListBucket on the bucket. Lookup needs
// s3:GetObject on the key, and s3:ListBucket on the bucket to tell an
// absent key: without it S3 answers a missing key with 403, which leaves
// the key unknown.
func Open(ctx context.Context, bucket string, opts Options) (*source.Source, error) {
	switch {
	case bucket == "" || strings.ContainsAny(bucket, "/\x00"):
		return nil, objfile.RedactError(fmt.Errorf("%w: bucket %q: a bucket's name, with no slash", listing.ErrInvalidRequest, bucket))
	case opts.MaxRequests < 0 || opts.RequestRate < 0:
		return nil, fmt.Errorf("%w: a negative MaxRequests or RequestRate", listing.ErrInvalidRequest)
	}
	if opts.Endpoint != "" && (opts.FIPS || opts.DualStack) {
		return nil, fmt.Errorf("%w: FIPS or DualStack with an Endpoint: they select among AWS's own endpoints", listing.ErrInvalidRequest)
	}
	if opts.Compat != "" {
		if _, err := s3source.ParseCompat(string(opts.Compat)); err != nil {
			return nil, fmt.Errorf("%w: Compat %q: %w", listing.ErrInvalidRequest, opts.Compat, err)
		}
	}

	st, err := s3source.OpenLive(ctx, s3source.Options{
		Bucket:          bucket,
		Endpoint:        opts.Endpoint,
		Region:          opts.Region,
		PathStyle:       opts.PathStyle,
		Profile:         opts.Profile,
		CredentialsFile: opts.CredentialsFile,
		Anonymous:       opts.Anonymous,
		Compat:          s3source.Compat(opts.Compat),
		RequestPayer:    opts.RequesterPays,
		FIPS:            opts.FIPS,
		DualStack:       opts.DualStack,
		Trust:           sourcetrust.Trust{CABundle: opts.CABundle},
		Workers:         opts.MaxRequests,
		Admission:       objhttp.Admission{Limiter: opts.MaxRequests > 0, RequestRate: opts.RequestRate},
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, objfile.RedactError(err)
	}
	return (*source.Source)(live.NewBucketSource(st, st.RequestURL)), nil
}

// optionsOf is o as Open takes it: the shared options and the S3 group.
func optionsOf(o live.Options) Options {
	return Options{
		Region:          o.S3.Region,
		Endpoint:        o.Endpoint,
		PathStyle:       o.S3.PathStyle,
		Profile:         o.S3.Profile,
		CredentialsFile: o.S3.CredentialsFile,
		Anonymous:       o.Anonymous,
		MaxRequests:     o.MaxRequests,
		RequestRate:     o.RequestRate,
		Compat:          Compat(o.S3.Compat),
		RequesterPays:   o.S3.RequesterPays,
		FIPS:            o.S3.FIPS,
		DualStack:       o.S3.DualStack,
		CABundle:        o.CABundle,
	}
}

// init links addresses s3://BUCKET to Open for source.Open.
func init() {
	live.Register("s3", live.Provider{Open: func(ctx context.Context, bucket string, o live.Options) (*live.Source, error) {
		s, err := Open(ctx, bucket, optionsOf(o))
		return (*live.Source)(s), err
	}, RequestURL: func(ctx context.Context, bucket string, o live.Options) (*url.URL, error) {
		return client.RequestURL(ctx, bucket, client.Config{
			Region: o.S3.Region, Endpoint: o.Endpoint, PathStyle: o.S3.PathStyle, Anonymous: o.Anonymous,
			Profile: o.S3.Profile, CredentialsFile: o.S3.CredentialsFile,
			FIPS: o.S3.FIPS, DualStack: o.S3.DualStack, Trust: sourcetrust.Trust{CABundle: o.CABundle},
		})
	}, ResolveAlias: resolveAlias})
}
