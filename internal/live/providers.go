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

// Options are source.Options as an Opener receives them. Package source
// converts its Options to this type, so the two must keep the same fields;
// source.Options documents them.
type Options struct {
	Region          string
	Endpoint        string
	PathStyle       bool
	Profile         string
	CredentialsFile string
	Anonymous       bool
	UserProject     string
	MaxRequests     int
	RequestRate     float64
	AzureRefuseHNS  bool
	S3Compat        string
	S3RequesterPays bool
	S3FIPS          bool
	S3DualStack     bool
	AzureAssumeFlat bool
	CABundle        string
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
