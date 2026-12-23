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
	if set := connectionFields(opts); len(set) > 0 {
		return nil, fmt.Errorf("Connection with %s: give each in Connection only", strings.Join(set, ", "))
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
		if c.CredentialsFile != "" {
			return nil, errors.New("Connection.CredentialsFile: a listing of an S3 bucket takes no credentials file; set AWS_SHARED_CREDENTIALS_FILE or give a Profile")
		}
		if v := endpointVariable(); c.Endpoint == "" && v != "" {
			return nil, fmt.Errorf("Connection without an Endpoint while %s is set: a listing would use it and source.Open does not; give the Endpoint, unset %s or set AWS_IGNORE_CONFIGURED_ENDPOINT_URLS=true", v, v)
		}
		text("endpoint-url", c.Endpoint)
		text("s3-region", c.Region)
		text("s3-profile", c.Profile)
		text("s3-compat", c.S3Compat)
		on("s3-path-style", c.PathStyle)
		on("no-s3-path-style", !c.PathStyle)
		text("s3-fips", strconv.FormatBool(c.S3FIPS))
		text("s3-dualstack", strconv.FormatBool(c.S3DualStack))
		on("s3-requester-pays", c.S3RequesterPays)
		on("anonymous", c.Anonymous)
	case "gs":
		text("endpoint-url", c.Endpoint)
		text("gcs-credentials-file", c.CredentialsFile)
		text("gcs-billing-project", c.UserProject)
		on("anonymous", c.Anonymous)
	case "az":
		if strings.Contains(opts.Source, "?") {
			return nil, errors.New("Connection: the source address has a query, which may hold a SAS; source.Open takes its credentials from the environment")
		}
		text("endpoint-url", c.Endpoint)
		on("azure-refuse-hns", c.AzureRefuseHNS)
		on("azure-assume-flat", c.AzureAssumeFlat)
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

// connectionFields names the fields of opts that are set and say what
// Connection says, or would reach the store in a way source.Open cannot:
// with a credential of their own, or without checking its certificate.
func connectionFields(opts *ListOptions) []string {
	var set []string
	for _, f := range []struct {
		name string
		set  bool
	}{
		{"Anonymous", opts.Anonymous},
		{"EndpointURL", opts.EndpointURL != ""},
		{"CABundle", opts.CABundle != ""},
		{"NoVerifySSL", opts.NoVerifySSL},
		{"Workers", opts.Workers != 0 && opts.Connection.MaxRequests != 0},
		{"NoAdaptiveLimit", opts.NoAdaptiveLimit && opts.Connection.MaxRequests != 0},
		{"RequestRate", opts.RequestRate != 0},
		{"AzureSASToken", opts.AzureSASToken != ""},
		{"AzureAssumeFlat", opts.AzureAssumeFlat},
		{"AzureRefuseHNS", opts.AzureRefuseHNS},
		{"GCSCredentialsFile", opts.GCSCredentialsFile != ""},
		{"GCSBillingProject", opts.GCSBillingProject != ""},
		{"S3Region", opts.S3Region != ""},
		{"S3Profile", opts.S3Profile != ""},
		{"S3RequesterPays", opts.S3RequesterPays},
		{"S3PathStyle", opts.S3PathStyle != nil},
		{"S3FIPS", opts.S3FIPS != nil},
		{"S3DualStack", opts.S3DualStack != nil},
		{"S3Compat", opts.S3Compat != ""},
		{"S3BearerTokenCommand", opts.S3BearerTokenCommand != ""},
		{"S3BearerTokenRefreshInterval", opts.S3BearerTokenRefreshInterval != 0},
	} {
		if f.set {
			set = append(set, f.name)
		}
	}
	return set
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
