// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"context"
	"errors"
	"fmt"
	"strconv"
	"strings"

	"github.com/varveio/swath/internal/source/s3/client"
	live "github.com/varveio/swath/source"
)

// connectionArgs is opts.Connection as swath list's arguments, for the
// scheme of opts.Source: every option source.Open reads for that scheme,
// and each default the command takes from elsewhere given explicitly, so
// that the run's record holds how the store was reached. An error is a
// connection a listing cannot be given as source.Open takes it.
func connectionArgs(ctx context.Context, opts *ListOptions) ([]string, error) {
	c := opts.Connection
	if c == nil {
		return nil, nil
	}
	if opts.Root != nil {
		return nil, errors.New("Connection with Root: a held directory has no connection")
	}
	if c.MaxRequests != 0 && (opts.Workers != 0 || opts.NoAdaptiveLimit) {
		return nil, errors.New("Connection.MaxRequests with Workers or NoAdaptiveLimit: give one bound on the requests in flight")
	}

	var args []string
	text := func(flag, value string) {
		if value != "" {
			args = append(args, "--"+flag+"="+value)
		}
	}
	on := func(flag string, set bool) {
		if set {
			args = append(args, "--"+flag)
		}
	}

	scheme, _, _ := strings.Cut(opts.Source, "://")
	switch scheme {
	case "s3":
		if v := configuredEndpoint(ctx, c); c.Endpoint == "" && v != "" {
			return nil, fmt.Errorf("Connection without an Endpoint while %s is set: a listing would use it and source.Open does not; give the Endpoint, unset %s or set AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true", v, v)
		}
		text("endpoint-url", c.Endpoint)
		text("s3-region", c.S3.Region)
		// An anonymous listing takes no profile and no file. source.Open
		// loads them, so one that cannot be loaded fails it alone, and uses
		// nothing of them but a region it was not given.
		switch {
		case !c.Anonymous:
			text("s3-credentials-file", c.S3.CredentialsFile)
			text("s3-profile", c.S3.Profile)
		case c.S3.Region == "" && (c.S3.Profile != "" || c.S3.CredentialsFile != ""):
			return nil, errors.New("an Anonymous Connection with an S3 Profile or CredentialsFile and no Region: source.Open would take a region from it, and a listing that sends no credentials reads neither; give the Region")
		}
		text("s3-compat", c.S3.Compat)
		on("s3-path-style", c.S3.PathStyle)
		on("no-s3-path-style", !c.S3.PathStyle)
		on("s3-fips", c.S3.FIPS)
		on("no-s3-fips", !c.S3.FIPS)
		on("s3-dualstack", c.S3.DualStack)
		on("no-s3-dualstack", !c.S3.DualStack)
		on("s3-requester-pays", c.S3.RequesterPays)
		on("anonymous", c.Anonymous)
	case "gs":
		text("endpoint-url", c.Endpoint)
		if !c.Anonymous {
			text("gcs-credentials-file", c.GCS.CredentialsFile)
		}
		text("gcs-billing-project", c.GCS.UserProject)
		on("anonymous", c.Anonymous)
	case "az":
		text("endpoint-url", c.Endpoint)
		on("azure-refuse-hns", c.Azure.RefuseHNS)
		on("azure-assume-flat", c.Azure.AssumeFlat)
		on("anonymous", c.Anonymous)
	case "vercel":
		if c.Anonymous {
			return nil, errors.New("an Anonymous Connection is not supported for vercel://")
		}
		text("vercel-token-env", c.Vercel.TokenEnv)
	case "hdfs":
		if c.Anonymous {
			return nil, errors.New("an Anonymous Connection is not supported for hdfs://")
		}
		if len(c.HDFS.NameNodes) > 0 && len(opts.HDFSNameNodes) > 0 {
			return nil, errors.New("Connection.HDFS.NameNodes with HDFSNameNodes: give NameNode addresses in one place")
		}
		for _, nn := range c.HDFS.NameNodes {
			args = append(args, "--hdfs-namenode="+nn)
		}
	default:
		return nil, errors.New("Connection: the source is not an s3://, gs://, az://, vercel:// or hdfs:// address")
	}

	text("ca-bundle", c.CABundle)
	if c.MaxRequests != 0 {
		text("workers", strconv.Itoa(c.MaxRequests))
	}
	if c.RequestRate != 0 {
		text("request-rate", strconv.FormatFloat(c.RequestRate, 'g', -1, 64))
	}
	return args, nil
}

// configuredEndpoint is the setting a listing of an S3 bucket takes its
// endpoint from when c gives none (client.ConfiguredEndpoint): a variable, or
// the endpoint_url of the profile the listing reads, which is none of c's
// when it is anonymous. "" for none, and for settings that do not load,
// which fail the listing itself.
func configuredEndpoint(ctx context.Context, c *live.Options) string {
	profile, file := c.S3.Profile, c.S3.CredentialsFile
	if c.Anonymous {
		profile, file = "", ""
	}
	e, from, err := client.ConfiguredEndpoint(ctx, c.Anonymous, profile, file)
	if err != nil || e == "" {
		return ""
	}
	return from
}
