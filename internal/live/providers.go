// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package live

import (
	"context"
	"maps"
	"net/url"
	"slices"
	"sync"
	"time"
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
	HDFS   HDFSOptions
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

// HDFSOptions are source.HDFSOptions.
type HDFSOptions struct {
	NameNodes []string
}

// Opener opens the location an address names after its scheme's "://":
// a bucket, or ACCOUNT/CONTAINER, with no trailing slash.
type Opener func(ctx context.Context, location string, opts Options) (*Source, error)

// RequestURL resolves the provider's request destination without sending a request.
type RequestURL func(ctx context.Context, location string, opts Options) (*url.URL, error)

// ResolveAliasOptions are source.ResolveAliasOptions as a provider's
// AliasResolver receives them, with the same fields; package source converts
// its own to them and documents them.
type ResolveAliasOptions struct {
	Profile         string
	CredentialsFile string
	Anonymous       bool
	CABundle        string
	NoVerifySSL     bool
	RequestRate     float64
	RequestTimeout  time.Duration
}

// AliasResolver completes an alias whose expansion needs reader-side
// discovery (environment, shared configuration, or a service lookup). It
// returns the discovered text options.
type AliasResolver func(ctx context.Context, scheme string, opts ResolveAliasOptions) (map[string]string, error)

// Provider opens sources, resolves request destinations, and resolves aliases
// for one address scheme.
type Provider struct {
	Open         Opener
	RequestURL   RequestURL
	ResolveAlias AliasResolver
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
