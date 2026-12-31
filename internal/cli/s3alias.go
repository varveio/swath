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
	if o.access.Region != "" {
		values["region"] = o.access.Region
	}
	if o.access.pathStyle.set {
		values["path_style"] = strconv.FormatBool(o.access.pathStyle.on)
	}
	if o.access.fips.set {
		values["fips"] = strconv.FormatBool(o.access.fips.on)
	}
	if o.access.dualStack.set {
		values["dualstack"] = strconv.FormatBool(o.access.dualStack.on)
	}

	exp, err := pubsource.ExpandAlias(address, values)
	if err != nil {
		return nil, cliAliasError(err)
	}

	implied := exp.Implied
	if exp.Pending != nil {
		res, err := pubsource.ResolveAlias(ctx, exp.Pending, pubsource.ResolveAliasOptions{
			Profile:         o.access.Profile,
			CredentialsFile: o.access.CredentialsFile,
			// A bearer token's listing has no key to look up a b2:// region with.
			// Unlike an anonymous one, it reads the profile as a signed one does.
			Anonymous:      o.shared.store.Anonymous || o.BearerCommand != "" && exp.Scheme == "b2",
			CABundle:       o.shared.transport.Trust.CABundle,
			NoVerifySSL:    o.shared.transport.Trust.NoVerify,
			RequestRate:    o.shared.admission.RequestRate,
			RequestTimeout: o.shared.transport.Timeout,
		})
		if err != nil {
			return nil, cliAliasError(err)
		}
		implied = res.Implied
	}
	return s3ImpliedFlags(implied)
}

// s3ImpliedFlags maps implied S3 option names to CLI flags in the command's
// canonical recording order. Any unmapped option is rejected rather than
// synthesized into a guessed flag name.
func s3ImpliedFlags(implied map[string]string) ([]registry.FlagValue, error) {
	if len(implied) == 0 {
		return nil, nil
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
			return nil, fmt.Errorf("S3 alias implied unmapped option %q", k)
		}
	}
	return out, nil
}

// s3OptionFlags maps S3 option names to their CLI flag spellings for
// user-facing CLI diagnostics.
var s3OptionFlags = map[string]string{
	"endpoint_url":     "--endpoint-url",
	"region":           "--s3-region",
	"path_style":       "--s3-path-style",
	"fips":             "--s3-fips",
	"dualstack":        "--s3-dualstack",
	"profile":          "--s3-profile",
	"credentials_file": "--s3-credentials-file",
	"ca_bundle":        "--ca-bundle",
	"compat":           "--s3-compat",
	"requester_pays":   "--s3-requester-pays",
}

func cliAliasMessage(msg string) string {
	msg = strings.ReplaceAll(msg, "endpoint_url", "--endpoint-url")
	msg = strings.ReplaceAll(msg, "option region", "--s3-region")
	msg = strings.ReplaceAll(msg, "verify TLS certificates", "remove --no-verify-ssl")
	return msg
}

// cliAliasError turns an alias validation or usage refusal from package source
// into a source.ErrUnsupported error with CLI flag names, while leaving
// credential, transport and cancellation errors unchanged for classification.
func cliAliasError(err error) error {
	var oe *pubsource.OptionError
	if errors.As(err, &oe) {
		msg := cliAliasMessage(oe.Err.Error())
		if flag, ok := s3OptionFlags[oe.Option]; ok && !strings.Contains(msg, flag) {
			msg = flag + ": " + msg
		}
		return source.Unsupported(errors.New(msg))
	}
	if errors.Is(err, listing.ErrInvalidRequest) {
		return source.Unsupported(errors.New(cliAliasMessage(err.Error())))
	}
	return err
}
