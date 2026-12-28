// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"context"
	"errors"
	"fmt"
	"net"
	"os"
	"strings"

	"github.com/varveio/swath/internal/live"
	storesource "github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/reader/listing"
)

// resolveAlias completes reader-side discovery for S3 alias schemes (b2 and
// r2), reading configured endpoints, CLOUDFLARE_ACCOUNT_ID, or calling
// Backblaze's b2_authorize_account under client.B2Endpoint's safeguards.
func resolveAlias(ctx context.Context, scheme string, opts live.ResolveAliasOptions) (map[string]string, error) {
	switch scheme {
	case "b2":
		return resolveB2Alias(ctx, opts)
	case "r2":
		return resolveR2Alias(ctx, opts)
	default:
		return nil, fmt.Errorf("%w: scheme %s:// needs no reader-side discovery", listing.ErrInvalidRequest, scheme)
	}
}

func b2LookupConfig(opts live.ResolveAliasOptions) client.Config {
	var retry objhttp.Retry
	retry.Rate = objhttp.NewRate(opts.RequestRate)
	return client.Config{
		Retry:           retry,
		Profile:         opts.Profile,
		CredentialsFile: opts.CredentialsFile,
		Anonymous:       opts.Anonymous,
		RequestTimeout:  opts.RequestTimeout,
		Trust:           storesource.Trust{CABundle: opts.CABundle, NoVerify: opts.NoVerifySSL},
	}
}

func resolveB2Alias(ctx context.Context, opts live.ResolveAliasOptions) (map[string]string, error) {
	endpoint, err := configuredServiceEndpoint(ctx, opts.Profile, opts.CredentialsFile, "Backblaze B2", func(e string) bool {
		return storesource.BackblazeRegion(e) != ""
	})
	if err != nil {
		return nil, classifyAliasError(ctx, err)
	}
	if endpoint == "" {
		endpoint, err = client.B2Endpoint(ctx, b2LookupConfig(opts))
		if err != nil {
			return nil, classifyAliasError(ctx, err)
		}
	}
	return map[string]string{
		"endpoint_url": endpoint,
		"region":       storesource.BackblazeRegion(endpoint),
	}, nil
}

func resolveR2Alias(ctx context.Context, opts live.ResolveAliasOptions) (map[string]string, error) {
	endpoint, err := configuredServiceEndpoint(ctx, opts.Profile, opts.CredentialsFile, "Cloudflare R2", storesource.CloudflareR2)
	if err != nil {
		return nil, classifyAliasError(ctx, err)
	}
	if endpoint == "" {
		account := os.Getenv("CLOUDFLARE_ACCOUNT_ID")
		if account == "" {
			return nil, storesource.Because(listing.ErrInvalidRequest, storesource.Unsupported(errors.New("r2:// needs your Cloudflare account ID: set CLOUDFLARE_ACCOUNT_ID, or give endpoint_url https://ACCOUNT_ID.r2.cloudflarestorage.com")))
		}
		endpoint = storesource.CloudflareR2Endpoint(account)
		if endpoint == "" {
			return nil, storesource.Because(listing.ErrInvalidRequest, storesource.Unsupported(errors.New("CLOUDFLARE_ACCOUNT_ID must be an account ID (32 hexadecimal digits)")))
		}
	}
	return map[string]string{"endpoint_url": endpoint}, nil
}

// configuredServiceEndpoint returns the AWS configured S3 endpoint when it
// belongs to the target service (ours), or "" when none or another store's
// endpoint is configured. A configured endpoint whose host belongs to the
// target service but fails HTTPURL (for example, carrying user information,
// a query or a non-HTTP scheme) is refused rather than silently falling back.
func configuredServiceEndpoint(ctx context.Context, profile, credentialsFile, service string, ours func(string) bool) (string, error) {
	e, from, err := client.ConfiguredEndpoint(ctx, profile, credentialsFile)
	if err != nil || e == "" || !matchesServiceEndpoint(e, ours) {
		return "", err
	}
	if _, ok := storesource.HTTPURL(e); !ok {
		return "", storesource.Because(listing.ErrInvalidRequest, storesource.Unsupported(fmt.Errorf(
			"%s is not a valid %s endpoint: want http(s)://host[:port][/path] without user information, a query or a fragment",
			from, service,
		)))
	}
	return e, nil
}

// matchesServiceEndpoint reports whether raw targets the service matched by
// ours, even when a malformed path, escape sequence, query, or userinfo causes
// url.Parse inside ours(raw) to fail.
func matchesServiceEndpoint(raw string, ours func(string) bool) bool {
	if ours(raw) {
		return true
	}
	host := rawAuthorityHost(raw)
	return host != "" && ours(host)
}

// rawAuthorityHost extracts the host from a possibly malformed endpoint URL
// without relying on net/url.Parse.
func rawAuthorityHost(raw string) string {
	s := strings.TrimSpace(raw)
	if _, after, ok := strings.Cut(s, "://"); ok {
		s = after
	}
	if i := strings.IndexAny(s, "/?#"); i >= 0 {
		s = s[:i]
	}
	if at := strings.LastIndexByte(s, '@'); at >= 0 {
		s = s[at+1:]
	}
	if s == "" {
		return ""
	}
	if host, _, err := net.SplitHostPort(s); err == nil {
		return host
	}
	return s
}

func classifyAliasError(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return err
	}
	if errors.Is(err, storesource.ErrUnsupported) {
		return storesource.Because(listing.ErrInvalidRequest, err)
	}
	return storesource.Because(objhttp.ListingClass(err), err)
}
