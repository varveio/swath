// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"context"
	"fmt"
	"net/url"
	"slices"
	"strings"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader/listing"
)

// Options configure Open: what every provider takes, and what one provider
// alone does under its name. A provider ignores another's group, and a
// shared field it does not read. The zero value reaches each provider's own
// service with the credentials the environment holds. Each provider
// package's own Options says what its fields mean in full.
type Options struct {
	// Endpoint replaces the provider's own service URL: an S3-compatible
	// store's, a GCS JSON API base URL, or an Azure endpoint such as
	// Azurite's. Not read by vercel.
	Endpoint string
	// Anonymous sends every request without credentials: a public
	// bucket's or container's. Not read by vercel or hdfs.
	Anonymous bool
	// CABundle is a PEM file of certificates trusted besides the system's. A file
	// that cannot be read, or holds no certificate, fails Open.
	CABundle string
	// MaxRequests bounds the requests in flight at once, through an
	// adaptive limiter. Zero sets no bound.
	MaxRequests int
	// RequestRate caps the requests sent per second, retries included.
	// Zero sets no cap.
	RequestRate float64

	// S3, GCS, Azure, Vercel and HDFS are the options of s3://, gs://,
	// az://, vercel:// and hdfs:// addresses alone.
	S3     S3Options
	GCS    GCSOptions
	Azure  AzureOptions
	Vercel VercelOptions
	HDFS   HDFSOptions
}

// S3Options are the Options of an S3 bucket, or of one on an S3-compatible
// store.
type S3Options struct {
	// Region is the bucket's region, which requests are signed for.
	Region string
	// PathStyle addresses the bucket in the URL's path instead of its
	// host name.
	PathStyle bool
	// Profile is the AWS shared configuration's profile.
	Profile string
	// CredentialsFile replaces the AWS shared credentials file.
	CredentialsFile string
	// Compat is the S3-compatible store the bucket is on: auto (the zero
	// value), s3, r2 or b2. The s3 package's Compat says what each means:
	// r2 lists Cloudflare R2 behind another host name.
	Compat string
	// RequesterPays accepts the request charges of a requester-pays
	// bucket.
	RequesterPays bool
	// FIPS and DualStack select AWS's FIPS and dual-stack (IPv6)
	// endpoints.
	FIPS, DualStack bool
}

// GCSOptions are the Options of a Google Cloud Storage bucket.
type GCSOptions struct {
	// CredentialsFile is a service-account or authorized-user JSON file.
	CredentialsFile string
	// UserProject is the project billed for the requests, which a
	// requester-pays bucket needs.
	UserProject string
}

// AzureOptions are the Options of an Azure Blob Storage container.
type AzureOptions struct {
	// RefuseHNS makes a walk refuse an account whose namespace is
	// hierarchical, or cannot be established, with v0.5.0-rc.1's
	// listing.ErrUnsupported ("only flat accounts are listed").
	RefuseHNS bool
	// AssumeFlat takes an account's namespace for flat where the account
	// does not tell, also with RefuseHNS.
	AssumeFlat bool
}

// VercelOptions are the Options of a Vercel Blob store.
type VercelOptions struct {
	// TokenEnv names the environment variable that holds the store's token,
	// PREFIX_READ_WRITE_TOKEN; BLOB_READ_WRITE_TOKEN when empty.
	TokenEnv string
}

// HDFSOptions are the Options of an HDFS namespace. HDFS supports listing
// through package command; source.Open does not open hdfs:// addresses.
type HDFSOptions struct {
	// NameNodes are the web addresses of the nameservice's NameNodes or
	// HttpFS gateway, http(s)://HOST:PORT, tried in order.
	NameNodes []string
}

// live is o as a provider's Opener receives it.
func (o Options) live() live.Options {
	return live.Options{
		Endpoint: o.Endpoint, Anonymous: o.Anonymous, CABundle: o.CABundle,
		MaxRequests: o.MaxRequests, RequestRate: o.RequestRate,
		S3: live.S3Options(o.S3), GCS: live.GCSOptions(o.GCS), Azure: live.AzureOptions(o.Azure), Vercel: live.VercelOptions(o.Vercel),
		HDFS: live.HDFSOptions{NameNodes: slices.Clone(o.HDFS.NameNodes)},
	}
}

// Open opens the location address names as a live source: s3://BUCKET,
// gs://BUCKET, az://ACCOUNT/CONTAINER or vercel://store_ID, with at most
// one trailing slash. A Vercel Blob store's token comes from
// BLOB_READ_WRITE_TOKEN or the variable Options.Vercel.TokenEnv names; the
// vercel package's Open also takes the token itself.
// An address names a bucket or container only: a key prefix goes in each
// request, and an address with one is listing.ErrInvalidRequest, as is an
// address of a scheme swath does not know, with an empty name, or with a
// query, fragment or user information in its authority.
//
// Open opens the providers compiled into the program: a program links
// one by importing its package, such as
//
//	import _ "github.com/varveio/swath/source/s3"
//
// or every one by importing github.com/varveio/swath/source/all. An
// address whose provider is not linked is listing.ErrUnsupported, its
// message naming the import to add. Otherwise Open is the provider's own
// Open, with its errors.
func Open(ctx context.Context, address string, opts Options) (*Source, error) {
	location, p, provider, err := resolve(address)
	if err != nil {
		return nil, err
	}
	if !p.Capabilities.Live || provider.Open == nil {
		return nil, fmt.Errorf("%w: %s (%s://) supports listing only; live source.Open is not supported", listing.ErrUnsupported, p.Label, p.Scheme)
	}
	s, err := provider.Open(ctx, location, opts.live())
	return (*Source)(s), err
}

// RequestURL returns the destination URL of a bucket or container request
// so callers can inspect its scheme, host and port before opening it. It
// accepts the same addresses and provider imports as Open. It resolves
// the endpoint without sending any request or retrieving credentials.
// For Azure it returns the Blob service destination.
func RequestURL(ctx context.Context, address string, opts Options) (*url.URL, error) {
	location, p, provider, err := resolve(address)
	if err != nil {
		return nil, err
	}
	if !p.Capabilities.Live || provider.RequestURL == nil {
		return nil, fmt.Errorf("%w: %s (%s://) supports listing only; live source.RequestURL is not supported", listing.ErrUnsupported, p.Label, p.Scheme)
	}
	u, err := provider.RequestURL(ctx, location, opts.live())
	return u, objfile.RedactError(err)
}

func resolve(address string) (string, protocol, live.Provider, error) {
	scheme, location, ok := strings.Cut(address, "://")
	p, known := protocolOf(scheme)
	location = strings.TrimSuffix(location, "/")
	parts := strings.Split(location, "/")
	if ok && strings.Contains(parts[0], "@") {
		return "", protocol{}, live.Provider{}, fmt.Errorf("%w: user information in the address authority is forbidden", listing.ErrInvalidRequest)
	}
	if !ok || !known || len(parts) != len(p.Address) || slices.Contains(parts, "") || strings.ContainsAny(location, "?#\x00") {
		return "", protocol{}, live.Provider{}, fmt.Errorf("%w: invalid address: not s3://BUCKET, gs://BUCKET, az://ACCOUNT/CONTAINER or vercel://store_ID (a key prefix goes in each request)", listing.ErrInvalidRequest)
	}
	for i, re := range addressPatterns[p.Scheme] {
		if re != nil && !re.MatchString(parts[i]) {
			return "", protocol{}, live.Provider{}, fmt.Errorf("%w: %s %s: want text that matches %s", listing.ErrInvalidRequest, p.Label, p.Address[i].Name, p.Address[i].Pattern)
		}
	}

	provider, err := p.provider()
	return location, p, provider, err
}
