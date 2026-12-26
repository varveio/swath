// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"context"
	"errors"
	"fmt"
	"os"

	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
)

// s3Aliases are the schemes that name a bucket at one S3-compatible service,
// and the function that finds the flags that reach it there.
var s3Aliases = map[string]func(context.Context, *s3Flagged) ([]registry.FlagValue, error){
	"t3": tigrisFlags, "tigris": tigrisFlags, // as Tigris's own command line has them
	"b2": b2Flags, // as Backblaze's has it
	"r2": r2Flags, // as DuckDB has it
}

// s3AliasFlags is the S3 provider's registry.Factory.AliasFlags.
func s3AliasFlags(ctx context.Context, scheme string, options any) ([]registry.FlagValue, error) {
	o, ok := options.(*s3Flagged)
	if !ok {
		return nil, fmt.Errorf("S3: options are %T, not the command line's", options)
	}
	return s3Aliases[scheme](ctx, o)
}

// tigrisFlags gives the one endpoint Tigris has, its region, and the
// virtual-host addressing it asks for.
func tigrisFlags(_ context.Context, o *s3Flagged) ([]registry.FlagValue, error) {
	if o.shared.store.Endpoint != "" {
		return nil, source.Unsupported(errors.New("t3:// is " + source.TigrisEndpoint + ": leave out --endpoint-url, or use s3://BUCKET with it"))
	}
	return []registry.FlagValue{{Name: endpointFlag, Value: source.TigrisEndpoint},
		{Name: "s3-region", Value: "auto"}, {Name: "no-s3-path-style", Value: "true"}}, nil
}

// b2Endpoint is client.B2Endpoint; a test replaces it.
var b2Endpoint = client.B2Endpoint

// b2Flags gives the endpoint of the bucket's region at Backblaze B2: the one
// of --s3-region, else the one configured, else the one Backblaze names for
// the key, asked at --request-rate.
func b2Flags(ctx context.Context, o *s3Flagged) ([]registry.FlagValue, error) {
	if o.shared.store.Endpoint == "" && o.Region != "" {
		endpoint := source.BackblazeEndpoint(o.Region)
		if endpoint == "" {
			return nil, source.Unsupported(fmt.Errorf("--s3-region %q is not a Backblaze B2 region, such as us-east-005", o.Region))
		}
		return []registry.FlagValue{{Name: endpointFlag, Value: endpoint}}, nil
	}
	endpoint, err := o.endpointAt(ctx, "b2:// needs a Backblaze B2 endpoint", func(e string) bool { return source.BackblazeRegion(e) != "" })
	if err == nil && endpoint == "" {
		var retry objhttp.Retry
		retry.Rate = objhttp.NewRate(o.shared.admission.RequestRate)
		endpoint, err = b2Endpoint(ctx, client.Config{Retry: retry, Profile: o.Profile, CredentialsFile: o.CredentialsFile, Anonymous: o.shared.store.Anonymous || o.BearerCommand != "",
			RequestTimeout: o.shared.transport.Timeout, Trust: o.shared.transport.Trust})
	}
	if err != nil {
		return nil, err
	}
	return []registry.FlagValue{{Name: endpointFlag, Value: endpoint}, {Name: "s3-region", Value: source.BackblazeRegion(endpoint)}}, nil
}

// r2Flags gives the endpoint of a Cloudflare account's buckets on R2: the one
// configured (a jurisdiction has its own), else the one of the account
// CLOUDFLARE_ACCOUNT_ID names, as for Cloudflare's own tools. Neither a
// bucket nor its keys tell the account.
func r2Flags(ctx context.Context, o *s3Flagged) ([]registry.FlagValue, error) {
	endpoint, err := o.endpointAt(ctx, "r2:// needs a Cloudflare R2 endpoint", source.CloudflareR2)
	if err != nil {
		return nil, err
	}
	if endpoint == "" {
		account := os.Getenv("CLOUDFLARE_ACCOUNT_ID")
		if account == "" {
			return nil, source.Unsupported(errors.New("r2:// needs your Cloudflare account ID: set CLOUDFLARE_ACCOUNT_ID, or give --endpoint-url https://ACCOUNT_ID.r2.cloudflarestorage.com"))
		}
		if endpoint = source.CloudflareR2Endpoint(account); endpoint == "" {
			return nil, source.Unsupported(errors.New("CLOUDFLARE_ACCOUNT_ID must be an account ID (32 hexadecimal digits)"))
		}
	}
	return []registry.FlagValue{{Name: endpointFlag, Value: endpoint}, {Name: "s3-region", Value: "auto"}}, nil
}

// endpointAt returns the endpoint given for a service: --endpoint-url, else
// the AWS settings'. One that is not the service's (ours) is refused with
// refusal if it is --endpoint-url, and ignored in the settings, which may be
// for another store.
func (o *s3Flagged) endpointAt(ctx context.Context, refusal string, ours func(string) bool) (string, error) {
	if e := o.shared.store.Endpoint; e != "" {
		if !ours(e) {
			return "", source.Unsupported(errors.New(refusal + ": use s3://BUCKET with this --endpoint-url"))
		}
		return e, nil
	}
	e, _, err := client.ConfiguredEndpoint(ctx, o.Profile, o.CredentialsFile)
	if err != nil || !ours(e) {
		return "", err
	}
	return e, nil
}
