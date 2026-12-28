// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli

import (
	"context"
	"errors"
	"fmt"
	"maps"
	"slices"
	"strconv"
	"strings"

	"github.com/varveio/swath/internal/registry"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/reader/listing"
	pubsource "github.com/varveio/swath/source"
	_ "github.com/varveio/swath/source/s3"
)

// s3AliasSchemes returns the S3 alias schemes published by source.Protocols,
// sorted by scheme.
func s3AliasSchemes() []string {
	for _, p := range pubsource.Protocols() {
		if p.Scheme != "s3" {
			continue
		}
		out := make([]string, len(p.Aliases))
		for i, a := range p.Aliases {
			out[i] = a.Scheme
		}
		return out
	}
	return nil
}

// s3AliasFlags is the S3 provider's registry.Factory.AliasFlags. It delegates
// alias expansion and reader-side discovery to source.ExpandAlias and
// source.ResolveAlias using the real alias address.
func s3AliasFlags(ctx context.Context, address string, options any) ([]registry.FlagValue, error) {
	o, ok := options.(*s3Flagged)
	if !ok {
		return nil, fmt.Errorf("S3: options are %T, not the command line's", options)
	}

	values := map[string]string{}
	if o.shared.store.Endpoint != "" {
		values["endpoint_url"] = o.shared.store.Endpoint
	}
	if o.Region != "" {
		values["region"] = o.Region
	}
	if o.pathStyleSet {
		values["path_style"] = strconv.FormatBool(o.PathStyle)
	}

	exp, err := pubsource.ExpandAlias(address, values)
	if err != nil {
		return nil, cliAliasError(err)
	}

	implied := exp.Implied
	if exp.Pending != nil {
		res, err := pubsource.ResolveAlias(ctx, exp.Pending, pubsource.ResolveAliasOptions{
			Profile:         o.Profile,
			CredentialsFile: o.CredentialsFile,
			Anonymous:       o.shared.store.Anonymous || o.BearerCommand != "",
			CABundle:        o.shared.transport.Trust.CABundle,
			NoVerifySSL:     o.shared.transport.Trust.NoVerify,
			RequestRate:     o.shared.admission.RequestRate,
			RequestTimeout:  o.shared.transport.Timeout,
		})
		if err != nil {
			return nil, cliAliasError(err)
		}
		implied = res.Implied
	}
	return s3ImpliedFlags(implied), nil
}

// s3ImpliedFlags maps implied S3 option names to CLI flags in the command's
// canonical recording order.
func s3ImpliedFlags(implied map[string]string) []registry.FlagValue {
	if len(implied) == 0 {
		return nil
	}
	var out []registry.FlagValue
	if v, ok := implied["endpoint_url"]; ok {
		out = append(out, registry.FlagValue{Name: endpointFlag, Value: v})
	}
	if v, ok := implied["region"]; ok {
		out = append(out, registry.FlagValue{Name: "s3-region", Value: v})
	}
	if v, ok := implied["path_style"]; ok {
		if v == "false" {
			out = append(out, registry.FlagValue{Name: "no-s3-path-style", Value: "true"})
		} else {
			out = append(out, registry.FlagValue{Name: "s3-path-style", Value: v})
		}
	}
	for _, k := range slices.Sorted(maps.Keys(implied)) {
		switch k {
		case "endpoint_url", "region", "path_style":
			continue
		default:
			out = append(out, registry.FlagValue{Name: "s3-" + strings.ReplaceAll(k, "_", "-"), Value: implied[k]})
		}
	}
	return out
}

// cliAliasError turns an alias validation or usage refusal from package source
// into a source.ErrUnsupported error with CLI flag names, while leaving
// credential, transport and cancellation errors unchanged for classification.
func cliAliasError(err error) error {
	var oe *pubsource.OptionError
	if errors.As(err, &oe) {
		msg := strings.ReplaceAll(oe.Err.Error(), "endpoint_url", "--endpoint-url")
		if oe.Option == "region" {
			msg = "--s3-region: " + msg
		}
		return source.Unsupported(errors.New(msg))
	}
	if errors.Is(err, listing.ErrInvalidRequest) {
		msg := strings.ReplaceAll(err.Error(), "endpoint_url", "--endpoint-url")
		return source.Unsupported(errors.New(msg))
	}
	return err
}
