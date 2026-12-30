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
	// SupportsAnonymous reports whether an offline provider-owned destination
	// recipe exists for anonymous access. Resolution requirements (such as
	// supplying region for b2://) still apply.
	SupportsAnonymous bool
	// Help is one sentence, without its period.
	Help string
}

// alias is an Alias paired with its offline expansion behavior.
type alias struct {
	Alias
	// alwaysEndpoint reports that expanding or resolving this alias always
	// supplies an endpoint_url, so AWS-only endpoint options (dualstack,
	// fips) are incompatible even before reader-side discovery runs.
	alwaysEndpoint bool
	// expand validates alias-specific option rules and returns any extra
	// implied options (beyond Alias.Defaults) and whether reader-side
	// discovery is still required.
	expand func(scheme string, values map[string]string) (extra map[string]string, needsLookup bool, err error)
}

func tigrisAlias(scheme string) alias {
	return alias{
		Alias: Alias{
			Scheme:            scheme,
			Label:             "Tigris",
			Defaults:          map[string]string{"endpoint_url": storesource.TigrisEndpoint, "path_style": "false", "region": "auto"},
			Resolution:        AliasStatic,
			SupportsAnonymous: true,
			Help:              "A Tigris bucket at https://t3.storage.dev with region auto and virtual-host addressing",
		},
		alwaysEndpoint: true,
		expand:         expandTigrisAlias,
	}
}

func expandTigrisAlias(scheme string, values map[string]string) (map[string]string, bool, error) {
	if _, hasEP := values["endpoint_url"]; hasEP {
		return nil, false, &OptionError{
			Option: "endpoint_url",
			Err:    errors.New(scheme + ":// is " + storesource.TigrisEndpoint + ": leave out endpoint_url, or use s3://BUCKET with it"),
		}
	}
	return nil, false, nil
}

func expandB2Alias(_ string, values map[string]string) (map[string]string, bool, error) {
	ep, hasEP := values["endpoint_url"]
	reg, hasReg := values["region"]
	switch {
	case hasEP:
		epRegion := storesource.BackblazeRegion(ep)
		if epRegion == "" {
			return nil, false, &OptionError{
				Option: "endpoint_url",
				Err:    errors.New("b2:// needs a Backblaze B2 endpoint: use s3://BUCKET with this endpoint_url"),
			}
		}
		if hasReg {
			if storesource.BackblazeEndpoint(reg) == "" {
				return nil, false, &OptionError{
					Option: "region",
					Err:    errors.New("not a Backblaze B2 region, such as us-east-005"),
				}
			}
			if reg != epRegion {
				return nil, false, &OptionError{
					Option: "region",
					Err:    fmt.Errorf("conflicts with endpoint_url region %s", epRegion),
				}
			}
			return nil, false, nil
		}
		return map[string]string{"region": epRegion}, false, nil

	case hasReg:
		derived := storesource.BackblazeEndpoint(reg)
		if derived == "" {
			return nil, false, &OptionError{
				Option: "region",
				Err:    errors.New("not a Backblaze B2 region, such as us-east-005"),
			}
		}
		return map[string]string{"endpoint_url": derived}, false, nil

	default:
		return nil, true, nil
	}
}

func expandR2Alias(_ string, values map[string]string) (map[string]string, bool, error) {
	if ep, hasEP := values["endpoint_url"]; hasEP {
		if !storesource.CloudflareR2(ep) {
			return nil, false, &OptionError{
				Option: "endpoint_url",
				Err:    errors.New("r2:// needs a Cloudflare R2 endpoint: use s3://BUCKET with this endpoint_url"),
			}
		}
		return nil, false, nil
	}
	return nil, true, nil
}

// ExpandedAlias is the offline expansion of an address and its text options
// (ExpandAlias).
type ExpandedAlias struct {
	// Scheme is the matched alias scheme in lower case, or empty when
	// address did not use a registered alias scheme.
	Scheme string
	// Protocol is the canonical protocol name (for example, "s3"), or empty
	// when address did not use a registered alias scheme.
	Protocol string
	// Address is the canonical URI (for example, "s3://bucket/key"),
	// preserving any key suffix byte-for-byte, or address unchanged when
	// address did not use an alias scheme.
	Address string
	// Options are the merged text options, where caller-supplied values
	// take precedence over implied defaults.
	Options map[string]string
	// Implied are only the option values implied by the alias that were not
	// explicitly supplied by the caller.
	Implied map[string]string
	// AnonymousSafe reports whether expansion completed offline to a
	// provider-owned destination supporting anonymous access, with no
	// explicit endpoint_url, credential or local options, and Pending == nil.
	AnonymousSafe bool
	// Pending describes reader-side discovery still needed to complete the
	// alias (ResolveAlias), or nil when ExpandAlias completed offline.
	Pending *AliasLookup
}

// AliasLookup describes reader-side discovery needed to finish expanding an
// alias (ResolveAlias). Obtain one from ExpandAlias; a zero value is invalid.
type AliasLookup struct {
	scheme          string
	protocol        string
	resolution      AliasResolution
	canonicalScheme string
	address         string
	given           map[string]string
	implied         map[string]string
}

// Scheme returns the matched alias scheme in lower case (for example, "b2" or "r2").
func (l *AliasLookup) Scheme() string {
	if l == nil {
		return ""
	}
	return l.scheme
}

// Address returns the canonical URI expanded from the alias (for example, "s3://bucket/key").
func (l *AliasLookup) Address() string {
	if l == nil {
		return ""
	}
	return l.address
}

// Protocol returns the canonical protocol name (for example, "s3").
func (l *AliasLookup) Protocol() string {
	if l == nil {
		return ""
	}
	return l.protocol
}

// Resolution returns the kind of reader-side discovery required.
func (l *AliasLookup) Resolution() AliasResolution {
	if l == nil {
		return ""
	}
	return l.resolution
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
// Scheme == "", Address unchanged, and a clone of values. Any key suffix
// after the bucket is preserved byte-for-byte without URL decoding or path
// cleaning. Note that Open and RequestURL take only the bucket address;
// callers pass any key prefix in each request.
//
// Invalid addresses (missing bucket, user information, query, fragment or NUL
// in the authority), unknown or invalid option values, and conflicting
// explicit or merged options (including AWS-only fips/dualstack on aliases
// that supply an endpoint) are refused offline with listing.ErrInvalidRequest
// (and *OptionError for option refusals), without quoting secrets.
func ExpandAlias(address string, values map[string]string) (ExpandedAlias, error) {
	rawScheme, rest, hasScheme := strings.Cut(address, "://")
	if !hasScheme {
		return ExpandedAlias{Address: address, Options: maps.Clone(values)}, nil
	}
	scheme := strings.ToLower(rawScheme)
	p, a, ok := aliasOf(scheme)
	if !ok {
		return ExpandedAlias{Address: address, Options: maps.Clone(values)}, nil
	}

	authority, _, _ := strings.Cut(rest, "/")
	if strings.ContainsAny(authority, "@?#\x00") {
		redacted := storesource.RedactRoot(address)
		if strings.ContainsRune(authority, '\x00') && redacted == address {
			redacted = scheme + "://[redacted]"
		}
		return ExpandedAlias{}, fmt.Errorf("%w: root %q: user information, a query, a fragment or a bucket's port in the authority is refused; use the provider's credential settings", listing.ErrInvalidRequest, redacted)
	}
	if authority == "" {
		return ExpandedAlias{}, fmt.Errorf("%w: not an %s://bucket[/prefix] URL: %q", listing.ErrInvalidRequest, p.Scheme, storesource.RedactRoot(address))
	}

	if _, err := p.decodeOptions(values, false); err != nil {
		return ExpandedAlias{}, err
	}

	extra, needsLookup, err := a.expand(a.Scheme, values)
	if err != nil {
		return ExpandedAlias{}, err
	}

	merged, implied := mergeAliasOptions(values, a.Defaults, extra)
	if _, err := p.decodeOptions(merged, a.alwaysEndpoint); err != nil {
		return ExpandedAlias{}, err
	}

	canonical := p.Scheme + "://" + rest
	out := ExpandedAlias{
		Scheme:        a.Scheme,
		Protocol:      p.Name,
		Address:       canonical,
		Options:       merged,
		Implied:       implied,
		AnonymousSafe: a.SupportsAnonymous && !needsLookup && !hasNonPlainOption(p, values),
	}
	if needsLookup {
		out.Pending = &AliasLookup{
			scheme:          a.Scheme,
			protocol:        p.Name,
			resolution:      a.Resolution,
			canonicalScheme: p.Scheme,
			address:         canonical,
			given:           maps.Clone(values),
			implied:         maps.Clone(implied),
		}
	}
	return out, nil
}

// ResolveAlias completes reader-side discovery for a pending AliasLookup
// returned by ExpandAlias. It may read the environment, shared AWS
// configuration, or contact the store's endpoint discovery API according to
// pending.Resolution().
//
// pending must be a non-zero AliasLookup returned by ExpandAlias; a nil or
// zero value is refused with listing.ErrInvalidRequest before any
// environment, file or network read. Profile, CredentialsFile and CABundle
// inherit values given to ExpandAlias when omitted in opts; contradictory
// non-empty values are refused with *OptionError (listing.ErrInvalidRequest).
//
// The alias's provider package must be compiled into the program (such as
// import _ "github.com/varveio/swath/source/s3"); otherwise ResolveAlias
// returns listing.ErrUnsupported naming the import to add.
func ResolveAlias(ctx context.Context, pending *AliasLookup, opts ResolveAliasOptions) (ResolvedAlias, error) {
	if pending == nil || pending.scheme == "" || pending.address == "" {
		return ResolvedAlias{}, fmt.Errorf("%w: invalid alias lookup: must come from ExpandAlias", listing.ErrInvalidRequest)
	}

	var err error
	if opts.Profile, err = mergeResolveOption("profile", pending.given["profile"], opts.Profile); err != nil {
		return ResolvedAlias{}, err
	}
	if opts.CredentialsFile, err = mergeResolveOption("credentials_file", pending.given["credentials_file"], opts.CredentialsFile); err != nil {
		return ResolvedAlias{}, err
	}
	if opts.CABundle, err = mergeResolveOption("ca_bundle", pending.given["ca_bundle"], opts.CABundle); err != nil {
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

	discovered, err := provider.ResolveAlias(ctx, pending.scheme, live.ResolveAliasOptions(opts))
	if err != nil {
		if ctx.Err() != nil {
			return ResolvedAlias{}, err
		}
		return ResolvedAlias{}, objfile.RedactError(err)
	}

	merged, implied := mergeAliasOptions(pending.given, pending.implied, discovered)
	_, disc := mergeAliasOptions(pending.given, discovered)
	return ResolvedAlias{
		Address:    pending.address,
		Options:    merged,
		Implied:    implied,
		Discovered: disc,
	}, nil
}

// mergeAliasOptions overlays layers onto given without overwriting explicit
// entries in given. It returns independent maps for the combined options and
// the non-explicit entries contributed by layers (nil when empty).
func mergeAliasOptions(given map[string]string, layers ...map[string]string) (merged, implied map[string]string) {
	merged = maps.Clone(given)
	for _, layer := range layers {
		for k, v := range layer {
			if v == "" || given[k] != "" {
				continue
			}
			if implied == nil {
				implied = map[string]string{}
			}
			implied[k] = v
		}
	}
	if len(implied) > 0 {
		if merged == nil {
			merged = make(map[string]string, len(implied))
		}
		maps.Copy(merged, implied)
	}
	return merged, implied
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

func aliasOf(scheme string) (protocol, alias, bool) {
	for _, p := range protocols {
		for _, a := range p.aliases {
			if a.Scheme == scheme {
				return p, a, true
			}
		}
	}
	return protocol{}, alias{}, false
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
