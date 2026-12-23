// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"errors"
	"fmt"
	"os"
	"strconv"
	"strings"
)

// usageExit is the exit code of a run refused for its options.
const usageExit = 2

// connectionArgs is opts.Connection as swath list's arguments, for the
// scheme of opts.Source: every option source.Open reads for that scheme,
// and each default the command takes from elsewhere given explicitly, so
// that the run's record holds how the store was reached. An error is a
// connection a listing cannot be given as source.Open takes it.
func connectionArgs(opts *ListOptions) ([]string, error) {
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
		if v := endpointVariable(); c.Endpoint == "" && v != "" {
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
		text("s3-fips", strconv.FormatBool(c.S3.FIPS))
		text("s3-dualstack", strconv.FormatBool(c.S3.DualStack))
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
	default:
		return nil, errors.New("Connection: the source is not an s3://, gs://, az:// or vercel:// address")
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

// endpointVariable is the variable a listing of an S3 bucket takes its
// endpoint from when it is given none, "" for none.
func endpointVariable() string {
	if strings.EqualFold(os.Getenv("AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"), "true") {
		return ""
	}
	for _, v := range []string{"AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"} {
		if os.Getenv(v) != "" {
			return v
		}
	}
	return ""
}
