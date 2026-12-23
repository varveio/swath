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

// Options configure Open. Each field names the providers that read it; a
// provider ignores a field another provider owns. Each provider package's
// own Options says what its fields mean in full, and the zero value
// reaches each provider's own service with the credentials the
// environment holds.
type Options struct {
	// Region is an S3 bucket's region, which requests are signed for.
	// Read by s3.
	Region string
	// Endpoint replaces the provider's own service URL: an S3-compatible
	// store's, a GCS JSON API base URL, or an Azure endpoint such as
	// Azurite's. Read by s3, gcs and azblob.
	Endpoint string
	// PathStyle addresses the bucket in the URL's path instead of its
	// host name. Read by s3.
	PathStyle bool
	// Profile is the AWS shared configuration's profile. Read by s3.
	Profile string
	// CredentialsFile replaces the AWS shared credentials file (s3), or
	// is a service-account or authorized-user JSON file (gcs). Read by s3
	// and gcs.
	CredentialsFile string
	// Anonymous sends every request without credentials: a public
	// bucket's or container's. Read by s3, gcs and azblob.
	Anonymous bool
	// UserProject is the project billed for the requests, which a
	// requester-pays bucket needs. Read by gcs.
	UserProject string
	// MaxRequests bounds the requests in flight at once, through an
	// adaptive limiter. Zero sets no bound. Read by s3, gcs, azblob and
	// vercel.
	MaxRequests int
	// RequestRate caps the requests sent per second, retries included.
	// Zero sets no cap. Read by s3, gcs, azblob and vercel.
	RequestRate float64
	// AzureRefuseHNS makes a walk refuse an account whose namespace is
	// hierarchical, or cannot be established, with v0.5.0-rc.1's
	// listing.ErrUnsupported ("only flat accounts are listed"). Read by
	// azblob, as its RefuseHNS.
	AzureRefuseHNS bool
	// S3Compat is the S3-compatible store an S3 bucket is on: auto (the
	// zero value), s3, r2 or b2. Read by s3, as its Compat, which says
	// what each means: r2 lists Cloudflare R2 behind another host name.
	S3Compat string
	// S3RequesterPays accepts the request charges of a requester-pays
	// bucket. Read by s3, as its RequesterPays.
	S3RequesterPays bool
	// S3FIPS and S3DualStack select AWS's FIPS and dual-stack (IPv6)
	// endpoints. Read by s3, as its FIPS and DualStack.
	S3FIPS, S3DualStack bool
	// AzureAssumeFlat takes an account's namespace for flat where the
	// account does not tell. Read by azblob, as its AssumeFlat.
	AzureAssumeFlat bool
	// CABundle is a PEM file of certificates trusted besides the system's. A file
	// that cannot be read, or holds no certificate, fails Open.
	// Read by s3, gcs, azblob and vercel.
	CABundle string
}

// addressable are the address schemes swath knows: the package under
// this one that provides each, and how many path segments its location
// has.
var addressable = map[string]struct {
	pkg      string
	segments int
}{
	"s3":     {"s3", 1},
	"gs":     {"gcs", 1},
	"az":     {"azblob", 2},
	"vercel": {"vercel", 1},
}

// Open opens the location address names as a live source: s3://BUCKET,
// gs://BUCKET, az://ACCOUNT/CONTAINER or vercel://store_ID, with at most
// one trailing slash. A Vercel Blob store's token comes from
// BLOB_READ_WRITE_TOKEN; the vercel package's Open also takes one.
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
	location, provider, err := resolve(address)
	if err != nil {
		return nil, err
	}
	s, err := provider.Open(ctx, location, live.Options(opts))
	return (*Source)(s), err
}

// RequestURL returns the destination URL of a bucket or container request
// so callers can inspect its scheme, host and port before opening it. It
// accepts the same addresses and provider imports as Open. It resolves
// the endpoint without sending any request or retrieving credentials.
// For Azure it returns the Blob service destination.
func RequestURL(ctx context.Context, address string, opts Options) (*url.URL, error) {
	location, provider, err := resolve(address)
	if err != nil {
		return nil, err
	}
	u, err := provider.RequestURL(ctx, location, live.Options(opts))
	return u, objfile.RedactError(err)
}

func resolve(address string) (string, live.Provider, error) {
	scheme, location, ok := strings.Cut(address, "://")
	p, known := addressable[scheme]
	location = strings.TrimSuffix(location, "/")
	parts := strings.Split(location, "/")
	if ok && strings.Contains(parts[0], "@") {
		return "", live.Provider{}, fmt.Errorf("%w: user information in the address authority is forbidden", listing.ErrInvalidRequest)
	}
	if !ok || !known || len(parts) != p.segments || slices.Contains(parts, "") || strings.ContainsAny(location, "?#\x00") {
		return "", live.Provider{}, objfile.RedactError(fmt.Errorf("%w: address %q: not s3://BUCKET, gs://BUCKET, az://ACCOUNT/CONTAINER or vercel://store_ID (a key prefix goes in each request)", listing.ErrInvalidRequest, address))
	}

	provider, ok := live.Lookup(scheme)
	if !ok {
		linked := "none"
		if s := live.Schemes(); len(s) > 0 {
			linked = strings.Join(s, ", ")
		}
		return "", live.Provider{}, fmt.Errorf("%w: address scheme %s:// is not compiled in (compiled in: %s); add import _ %q",
			listing.ErrUnsupported, scheme, linked, "github.com/varveio/swath/source/"+p.pkg)
	}

	return location, provider, nil
}
