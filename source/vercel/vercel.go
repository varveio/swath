// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package vercel opens a Vercel Blob store as a live source.Source.
//
// A page is in byte order, as every source.Source's is. Vercel documents
// no order for its folded listing, so a level that one answer holds whole
// (at most 1,000 entries) is sorted, and each later page of it reads it
// whole again. A level longer than one answer is paged in Vercel's order
// and checked: once it shows a key out of byte order, the page is
// listing.ErrUnsupported, since sorting each answer cannot make byte
// order across answers. A lookup lists the key's own level, with the key
// as the prefix, until a blob of exactly that pathname comes or the level
// ends. A walk is the command's folder walk, each folder read whole and
// sorted. These have been checked against a fake of the list API, not
// against a live store.
//
// The API is experimental: it may change in any release.
package vercel

import (
	"context"
	"fmt"
	"net/http"
	"net/url"

	"github.com/varveio/swath/internal/live"
	sourcetrust "github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	vercelsource "github.com/varveio/swath/internal/source/vercel"
	"github.com/varveio/swath/internal/source/vercel/client"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

// Options configure a Vercel Blob source. The zero value reaches Vercel's
// service with the token in the environment's BLOB_READ_WRITE_TOKEN, as
// the swath command does.
type Options struct {
	// Token is the store's read-write token, vercel_blob_rw_ID_SECRET,
	// whose ID is the store's without "store_". Empty reads the environment
	// variable TokenEnv names.
	Token string
	// TokenEnv names the environment variable that holds the token when Token
	// is empty: PREFIX_READ_WRITE_TOKEN, as Vercel names one for each store of
	// a project. Empty is BLOB_READ_WRITE_TOKEN; a name of another form is
	// listing.ErrInvalidRequest, so that no other variable is ever sent.
	TokenEnv string
	// MaxRequests bounds the requests in flight at once across every call
	// on the source, through an adaptive limiter that lowers the bound
	// while the service throttles and raises it back. Zero sets no bound.
	MaxRequests int
	// RequestRate caps the requests the source sends per second, retries
	// included. Zero sets no cap.
	RequestRate float64
	// CABundle is a PEM file of certificates trusted besides the system's. A file
	// that cannot be read, or holds no certificate, fails Open.
	CABundle string
}

// Open opens store, store_ID as Vercel shows it, as a live source. It
// checks the token and builds the source's client, and sends nothing: a
// store that is not there, or that refuses the token, fails the first
// call, not Open. A store ID of the wrong form is
// listing.ErrInvalidRequest; a token that is missing, is not a read-write
// token or is another store's is listing.ErrAuth. The caller closes the
// source.
//
// Every call is a folded listing, which the read-write token allows.
func Open(ctx context.Context, store string, opts Options) (*source.Source, error) {
	return open(ctx, store, opts, nil)
}

// open is Open, its requests sent through hc when it is not nil.
func open(ctx context.Context, store string, opts Options, hc *http.Client) (*source.Source, error) {
	if opts.MaxRequests < 0 || opts.RequestRate < 0 {
		return nil, fmt.Errorf("%w: a negative MaxRequests or RequestRate", listing.ErrInvalidRequest)
	}
	if opts.TokenEnv != "" {
		if err := vercelsource.CheckTokenEnv(opts.TokenEnv); err != nil {
			return nil, fmt.Errorf("%w: TokenEnv: %w", listing.ErrInvalidRequest, err)
		}
	}

	st, err := vercelsource.OpenLive(ctx, store, vercelsource.Options{
		Token:      opts.Token,
		TokenEnv:   opts.TokenEnv,
		Trust:      sourcetrust.Trust{CABundle: opts.CABundle},
		Workers:    opts.MaxRequests,
		Admission:  objhttp.Admission{Limiter: opts.MaxRequests > 0, RequestRate: opts.RequestRate},
		HTTPClient: hc,
	})
	if err != nil {
		if ctx.Err() != nil {
			return nil, ctx.Err()
		}
		return nil, objfile.RedactError(err)
	}
	return (*source.Source)(live.NewBucketSource(st, func(context.Context) (*url.URL, error) {
		return requestURL()
	})), nil
}

// init links addresses vercel://store_ID to Open for source.Open.
func init() {
	live.Register("vercel", live.Provider{Open: func(ctx context.Context, store string, o live.Options) (*live.Source, error) {
		s, err := Open(ctx, store, optionsOf(o))
		return (*live.Source)(s), err
	}, RequestURL: func(context.Context, string, live.Options) (*url.URL, error) {
		return requestURL()
	}})
}

// optionsOf is o as Open takes it: the shared options Vercel reads and the
// Vercel group. The token comes from the environment.
func optionsOf(o live.Options) Options {
	return Options{
		MaxRequests: o.MaxRequests,
		RequestRate: o.RequestRate,
		CABundle:    o.CABundle,
		TokenEnv:    o.Vercel.TokenEnv,
	}
}

// requestURL is the fixed endpoint every request goes to.
func requestURL() (*url.URL, error) {
	return url.Parse(client.Endpoint)
}
