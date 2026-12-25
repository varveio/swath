// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package live

import (
	"context"
	"maps"
	"net/url"
	"slices"
	"sync"
)

// Options are source.Options as an Opener receives them, with the same
// fields; package source converts its own to them and documents them.
type Options struct {
	Endpoint    string
	Anonymous   bool
	CABundle    string
	MaxRequests int
	RequestRate float64

	S3     S3Options
	GCS    GCSOptions
	Azure  AzureOptions
	Vercel VercelOptions
}

// S3Options are source.S3Options.
type S3Options struct {
	Region          string
	PathStyle       bool
	Profile         string
	CredentialsFile string
	Compat          string
	RequesterPays   bool
	FIPS, DualStack bool
}

// GCSOptions are source.GCSOptions.
type GCSOptions struct {
	CredentialsFile string
	UserProject     string
}

// AzureOptions are source.AzureOptions.
type AzureOptions struct {
	RefuseHNS  bool
	AssumeFlat bool
}

// VercelOptions are source.VercelOptions.
type VercelOptions struct {
	TokenEnv string
}

// Opener opens the location an address names after its scheme's "://":
// a bucket, or ACCOUNT/CONTAINER, with no trailing slash.
type Opener func(ctx context.Context, location string, opts Options) (*Source, error)

// RequestURL resolves the provider's request destination without sending a request.
type RequestURL func(ctx context.Context, location string, opts Options) (*url.URL, error)

// Provider opens sources and resolves request destinations for one address scheme.
type Provider struct {
	Open       Opener
	RequestURL RequestURL
}

// providers are the providers linked into the program, by address scheme.
// Each provider package registers its own in init.
var providers = struct {
	sync.RWMutex
	m map[string]Provider
}{m: map[string]Provider{}}

// Register associates a provider with an address scheme. Registering a
// scheme twice panics, as sql.Register does.
func Register(scheme string, provider Provider) {
	providers.Lock()
	defer providers.Unlock()

	if _, ok := providers.m[scheme]; ok {
		panic("live: Register called twice for scheme " + scheme)
	}
	providers.m[scheme] = provider
}

// Lookup returns the provider registered for scheme.
func Lookup(scheme string) (Provider, bool) {
	providers.RLock()
	defer providers.RUnlock()

	open, ok := providers.m[scheme]
	return open, ok
}

// Schemes returns the registered schemes, sorted.
func Schemes() []string {
	providers.RLock()
	defer providers.RUnlock()

	return slices.Sorted(maps.Keys(providers.m))
}
