// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strings"
	"time"

	"github.com/varveio/swath/internal/live"
	storesource "github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader/listing"
)

// AliasResolution says what completing an alias needs beyond its static
// defaults.
type AliasResolution string

const (
	// AliasStatic completes offline from the alias's static defaults and
	// explicit options alone.
	AliasStatic AliasResolution = "static"
	// AliasReaderEnv may read the reader's environment or shared
	// configuration when no explicit endpoint is given.
	AliasReaderEnv AliasResolution = "reader_env"
	// AliasReaderLookup may read the reader's environment or shared
	// configuration and contact the service when neither an endpoint nor a
	// region is given.
	AliasReaderLookup AliasResolution = "reader_lookup"
)

// An Alias describes an address scheme that expands to a protocol at one
// service, such as t3:// for Tigris, b2:// for Backblaze B2, or r2:// for
// Cloudflare R2 on S3.
type Alias struct {
	// Scheme is the alias's address scheme in lower case: b2, r2, t3 or
	// tigris.
	Scheme string
	// Label is the service's name for people: "Backblaze B2",
	// "Cloudflare R2", "Tigris".
	Label string
	// Defaults are the static option values implied by the alias when not
	// given explicitly.
	Defaults map[string]string
	// Resolution says whether completing the alias needs only static
	// defaults, the reader's environment/configuration, or a service lookup.
	Resolution AliasResolution
	// Public reports whether a provider-owned public destination recipe
	// exists offline without reader-specific credentials or account IDs.
	Public bool
	// Help is one sentence, without its period.
	Help string
}

// ExpandedAlias is the offline expansion of an address and its text options
// (ExpandAlias).
type ExpandedAlias struct {
	// Aliased reports whether address used a registered alias scheme. When
	// false, Address is address unchanged, Options is a clone of values,
	// and the remaining fields are zero.
	Aliased bool
	// Scheme is the matched alias scheme in lower case.
	Scheme string
	// Protocol is the canonical protocol name (for example, "s3").
	Protocol string
	// Address is the canonical URI (for example, "s3://bucket/key"),
	// preserving any key suffix byte-for-byte.
	Address string
	// Options are the merged text options, where caller-supplied values
	// take precedence over implied defaults.
	Options map[string]string
	// Implied are only the option values implied by the alias that were not
	// explicitly supplied by the caller.
	Implied map[string]string
	// PublicSafe reports whether the expansion resolved offline to a
	// provider-owned public destination without an explicit endpoint_url,
	// credentials or local options, and with Pending == nil.
	PublicSafe bool
	// Pending describes reader-side discovery still needed to complete the
	// alias (ResolveAlias), or nil when ExpandAlias completed offline.
	Pending *AliasLookup
}

// AliasLookup describes reader-side discovery needed to finish expanding an
// alias (ResolveAlias). It must be obtained from ExpandAlias and passed to
// ResolveAlias without modification.
type AliasLookup struct {
	// Scheme is the matched alias scheme in lower case.
	Scheme string
	// Protocol is the canonical protocol name (for example, "s3").
	Protocol string
	// Resolution is the kind of reader-side discovery required.
	Resolution AliasResolution

	valid           bool
	scheme          string
	protocol        string
	resolution      AliasResolution
	canonicalScheme string
	address         string
	given           map[string]string
	implied         map[string]string
}

// ResolveAliasOptions configure reader-side discovery in ResolveAlias.
type ResolveAliasOptions struct {
	// Profile is the AWS shared configuration profile to read for
	// configured endpoints and credentials. When empty, ResolveAlias uses
	// any profile supplied to ExpandAlias; a different non-empty value is
	// refused with listing.ErrInvalidRequest.
	Profile string
	// CredentialsFile replaces the shared credentials file. When empty,
	// ResolveAlias uses any credentials_file supplied to ExpandAlias; a
	// different non-empty value is refused with listing.ErrInvalidRequest.
	CredentialsFile string
	// Anonymous prevents loading credentials or sending credentialed
	// discovery requests.
	Anonymous bool
	// CABundle is a PEM file of certificates trusted besides the system's.
	// When empty, ResolveAlias uses any ca_bundle supplied to ExpandAlias;
	// a different non-empty value is refused with listing.ErrInvalidRequest.
	CABundle string
	// NoVerifySSL disables TLS certificate verification. Discovery calls
	// that send a secret (such as b2://) refuse it.
	NoVerifySSL bool
	// RequestRate caps discovery requests sent per second. Zero sets no cap.
	RequestRate float64
	// RequestTimeout bounds each discovery attempt. Zero uses the
	// provider's default timeout.
	RequestTimeout time.Duration
}

// ResolvedAlias is the result of completing an AliasLookup with reader-side
// discovery (ResolveAlias).
type ResolvedAlias struct {
	// Address is the canonical URI from the expansion.
	Address string
	// Options are the complete merged text options: caller-supplied values,
	// static alias defaults, and discovered options, with caller values
	// taking precedence.
	Options map[string]string
	// Implied are all options implied or discovered by the alias that were
	// not explicitly supplied by the caller.
	Implied map[string]string
	// Discovered are the options discovered by ResolveAlias itself that were
	// not explicitly supplied by the caller.
	Discovered map[string]string
}

// ExpandAlias expands an alias address (such as t3://bucket/prefix,
// tigris://bucket, b2://bucket or r2://bucket) and its text options into the
// canonical protocol address and merged options without reading the
// environment, configuration files or the network.
//
// When address does not use a registered alias scheme, ExpandAlias returns
// Aliased: false, Address unchanged, and a clone of values. Any key suffix
// after the bucket is preserved byte-for-byte without URL decoding or path
// cleaning. Note that Open and RequestURL take only the bucket address;
// callers pass any key prefix in each request.
//
// Invalid addresses (missing bucket, user information, query, fragment or NUL
// in the authority), unknown or empty option values, and conflicting explicit
// options are refused with an error matching listing.ErrInvalidRequest (and
// *OptionError for option refusals), without quoting secrets.
func ExpandAlias(address string, values map[string]string) (ExpandedAlias, error) {
	rawScheme, rest, hasScheme := strings.Cut(address, "://")
	if !hasScheme {
		return ExpandedAlias{Address: address, Options: maps.Clone(values)}, nil
	}
	scheme := strings.ToLower(rawScheme)
	p, alias, ok := aliasOf(scheme)
	if !ok {
		return ExpandedAlias{Address: address, Options: maps.Clone(values)}, nil
	}

	authority, _, _ := strings.Cut(rest, "/")
	if strings.ContainsAny(authority, "@?#\x00") {
		redacted := storesource.RedactRoot(address)
		if strings.ContainsRune(authority, '\x00') && redacted == address {
			redacted = scheme + "://[redacted]"
		}
		return ExpandedAlias{}, fmt.Errorf("%w: root %q: user information, a query or a fragment in the authority is refused; use the provider's credential settings", listing.ErrInvalidRequest, redacted)
	}
	if authority == "" {
		return ExpandedAlias{}, fmt.Errorf("%w: not an %s://bucket[/prefix] URL: %q", listing.ErrInvalidRequest, p.Scheme, storesource.RedactRoot(address))
	}

	for _, name := range slices.Sorted(maps.Keys(values)) {
		i := slices.IndexFunc(p.options, func(o option) bool { return o.Name == name })
		if i < 0 {
			return ExpandedAlias{}, &OptionError{Option: name, Err: fmt.Errorf("%s has no such option", p.Label)}
		}
		if values[name] == "" {
			return ExpandedAlias{}, &OptionError{Option: name, Err: errors.New("empty: leave the option out for its default")}
		}
	}

	canonical := p.Scheme + "://" + rest
	merged := maps.Clone(values)
	var implied map[string]string
	explicit := func(name string) (string, bool) {
		v, ok := values[name]
		return v, ok
	}
	imply := func(name, value string) {
		if _, has := explicit(name); has {
			return
		}
		if implied == nil {
			implied = map[string]string{}
		}
		implied[name] = value
		if merged == nil {
			merged = map[string]string{}
		}
		merged[name] = value
	}

	for _, name := range slices.Sorted(maps.Keys(alias.Defaults)) {
		imply(name, alias.Defaults[name])
	}

	out := ExpandedAlias{
		Aliased:  true,
		Scheme:   alias.Scheme,
		Protocol: p.Name,
		Address:  canonical,
	}

	switch alias.Scheme {
	case "t3", "tigris":
		if _, hasEP := explicit("endpoint_url"); hasEP {
			return ExpandedAlias{}, &OptionError{
				Option: "endpoint_url",
				Err:    errors.New(alias.Scheme + ":// is " + storesource.TigrisEndpoint + ": leave out endpoint_url, or use s3://BUCKET with it"),
			}
		}
		out.PublicSafe = !hasNonPlainOption(p, values)

	case "b2":
		ep, hasEP := explicit("endpoint_url")
		reg, hasReg := explicit("region")
		switch {
		case hasEP:
			if _, ok := storesource.HTTPURL(ep); !ok {
				return ExpandedAlias{}, &OptionError{
					Option: "endpoint_url",
					Err:    errors.New("want http(s)://host[:port][/path] without user information, a query or a fragment"),
				}
			}
			epRegion := storesource.BackblazeRegion(ep)
			if epRegion == "" {
				return ExpandedAlias{}, &OptionError{
					Option: "endpoint_url",
					Err:    errors.New("b2:// needs a Backblaze B2 endpoint: use s3://BUCKET with this endpoint_url"),
				}
			}
			if hasReg {
				if storesource.BackblazeEndpoint(reg) == "" {
					return ExpandedAlias{}, &OptionError{
						Option: "region",
						Err:    errors.New("not a Backblaze B2 region, such as us-east-005"),
					}
				}
				if reg != epRegion {
					return ExpandedAlias{}, &OptionError{
						Option: "region",
						Err:    fmt.Errorf("conflicts with endpoint_url region %s", epRegion),
					}
				}
			} else {
				imply("region", epRegion)
			}
		case hasReg:
			derived := storesource.BackblazeEndpoint(reg)
			if derived == "" {
				return ExpandedAlias{}, &OptionError{
					Option: "region",
					Err:    errors.New("not a Backblaze B2 region, such as us-east-005"),
				}
			}
			imply("endpoint_url", derived)
			out.PublicSafe = !hasNonPlainOption(p, values)
		default:
			out.Pending = newAliasLookup(alias, p, canonical, values, implied)
		}

	case "r2":
		if ep, hasEP := explicit("endpoint_url"); hasEP {
			if _, ok := storesource.HTTPURL(ep); !ok {
				return ExpandedAlias{}, &OptionError{
					Option: "endpoint_url",
					Err:    errors.New("want http(s)://host[:port][/path] without user information, a query or a fragment"),
				}
			}
			if !storesource.CloudflareR2(ep) {
				return ExpandedAlias{}, &OptionError{
					Option: "endpoint_url",
					Err:    errors.New("r2:// needs a Cloudflare R2 endpoint: use s3://BUCKET with this endpoint_url"),
				}
			}
		} else {
			out.Pending = newAliasLookup(alias, p, canonical, values, implied)
		}
	}

	out.Options = merged
	out.Implied = implied
	return out, nil
}

func newAliasLookup(alias Alias, p protocol, canonical string, given, implied map[string]string) *AliasLookup {
	return &AliasLookup{
		Scheme:          alias.Scheme,
		Protocol:        p.Name,
		Resolution:      alias.Resolution,
		valid:           true,
		scheme:          alias.Scheme,
		protocol:        p.Name,
		resolution:      alias.Resolution,
		canonicalScheme: p.Scheme,
		address:         canonical,
		given:           maps.Clone(given),
		implied:         maps.Clone(implied),
	}
}

// ResolveAlias completes reader-side discovery for a pending AliasLookup
// returned by ExpandAlias. It may read the environment, shared AWS
// configuration, or contact the store's endpoint discovery API according to
// pending.Resolution.
//
// pending must come unmodified from ExpandAlias; fabricated or mutated lookups
// are refused with listing.ErrInvalidRequest before any environment, file or
// network read. Profile, CredentialsFile and CABundle inherit values given to
// ExpandAlias when omitted in opts; contradictory non-empty values are refused
// with *OptionError (listing.ErrInvalidRequest).
//
// The alias's provider package must be compiled into the program (such as
// import _ "github.com/varveio/swath/source/s3"); otherwise ResolveAlias
// returns listing.ErrUnsupported naming the import to add.
func ResolveAlias(ctx context.Context, pending *AliasLookup, opts ResolveAliasOptions) (ResolvedAlias, error) {
	if pending == nil || !pending.valid ||
		pending.Scheme != pending.scheme ||
		pending.Protocol != pending.protocol ||
		pending.Resolution != pending.resolution {
		return ResolvedAlias{}, fmt.Errorf("%w: invalid alias lookup: must come unmodified from ExpandAlias", listing.ErrInvalidRequest)
	}

	profile, err := mergeResolveOption("profile", pending.given["profile"], opts.Profile)
	if err != nil {
		return ResolvedAlias{}, err
	}
	credsFile, err := mergeResolveOption("credentials_file", pending.given["credentials_file"], opts.CredentialsFile)
	if err != nil {
		return ResolvedAlias{}, err
	}
	caBundle, err := mergeResolveOption("ca_bundle", pending.given["ca_bundle"], opts.CABundle)
	if err != nil {
		return ResolvedAlias{}, err
	}

	p, ok := protocolOf(pending.canonicalScheme)
	if !ok {
		return ResolvedAlias{}, fmt.Errorf("%w: unknown alias protocol %q", listing.ErrInvalidRequest, pending.protocol)
	}
	provider, err := p.provider()
	if err != nil {
		return ResolvedAlias{}, err
	}
	if provider.ResolveAlias == nil {
		return ResolvedAlias{}, fmt.Errorf("%w: scheme %s:// has no alias resolver", listing.ErrUnsupported, pending.scheme)
	}

	discovered, err := provider.ResolveAlias(ctx, pending.scheme, live.AliasResolveOptions{
		Profile:         profile,
		CredentialsFile: credsFile,
		Anonymous:       opts.Anonymous,
		CABundle:        caBundle,
		NoVerifySSL:     opts.NoVerifySSL,
		RequestRate:     opts.RequestRate,
		RequestTimeout:  opts.RequestTimeout,
	})
	if err != nil {
		if ctx.Err() != nil {
			return ResolvedAlias{}, err
		}
		return ResolvedAlias{}, objfile.RedactError(err)
	}

	merged := maps.Clone(pending.given)
	implied := maps.Clone(pending.implied)
	for k, v := range implied {
		if merged == nil {
			merged = map[string]string{}
		}
		merged[k] = v
	}
	var disc map[string]string
	for _, k := range slices.Sorted(maps.Keys(discovered)) {
		v := discovered[k]
		if v == "" || pending.given[k] != "" {
			continue
		}
		if merged == nil {
			merged = map[string]string{}
		}
		if implied == nil {
			implied = map[string]string{}
		}
		if disc == nil {
			disc = map[string]string{}
		}
		merged[k] = v
		implied[k] = v
		disc[k] = v
	}

	return ResolvedAlias{
		Address:    pending.address,
		Options:    merged,
		Implied:    implied,
		Discovered: disc,
	}, nil
}

func mergeResolveOption(name, fromExpand, fromOpts string) (string, error) {
	if fromExpand != "" && fromOpts != "" && fromExpand != fromOpts {
		return "", &OptionError{Option: name, Err: errors.New("conflicts with ResolveAliasOptions")}
	}
	if fromOpts != "" {
		return fromOpts, nil
	}
	return fromExpand, nil
}

func aliasOf(scheme string) (protocol, Alias, bool) {
	for _, p := range protocols {
		for _, a := range p.Aliases {
			if a.Scheme == scheme {
				return p, a, true
			}
		}
	}
	return protocol{}, Alias{}, false
}

// hasNonPlainOption reports whether values supplies any option whose class is
// not ClassPlain (or any option p does not know).
func hasNonPlainOption(p protocol, values map[string]string) bool {
	for name := range values {
		i := slices.IndexFunc(p.options, func(o option) bool { return o.Name == name })
		if i < 0 || p.options[i].Class != ClassPlain {
			return true
		}
	}
	return false
}
