// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"cmp"
	"context"
	"errors"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/aws"
	"github.com/aws/aws-sdk-go-v2/config"
	"github.com/aws/smithy-go/logging"

	"github.com/varveio/swath/internal/source/objhttp"
)

// ConfiguredEndpoint returns the S3 endpoint the AWS settings give, and the
// setting that gives it: AWS_ENDPOINT_URL_S3, AWS_ENDPOINT_URL, or the
// profile's endpoint_url. An empty endpoint is Amazon's.
// AWS_IGNORE_CONFIGURED_ENDPOINT_URLS, or if it is not set the profile's
// ignore_configured_endpoint_urls, turns all three off.
func ConfiguredEndpoint(ctx context.Context, profile string) (endpoint, from string, err error) {
	const ignore = "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"
	if strings.EqualFold(os.Getenv(ignore), "true") {
		return "", "", nil
	}
	own, ignored, err := profileEndpoint(ctx, profile)
	if err != nil || ignored && os.Getenv(ignore) == "" {
		return "", "", err
	}
	for _, v := range []string{"AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"} {
		if e := os.Getenv(v); e != "" {
			return e, v, nil
		}
	}
	if own == "" {
		return "", "", nil
	}
	return own, "the profile's endpoint_url", nil
}

// profileEndpoint returns the S3 endpoint the shared configuration files set
// for profile, and whether they say to ignore configured endpoints. The SDK
// reads the files, as it does for the credentials.
//
// Where both files hold the profile, the SDK (config v1.34.1) drops these two
// settings of the credentials file, so that file is read alone first.
func profileEndpoint(ctx context.Context, profile string) (endpoint string, ignored bool, err error) {
	profile = cmp.Or(profile, os.Getenv("AWS_PROFILE"), os.Getenv("AWS_DEFAULT_PROFILE"), config.DefaultSharedConfigProfile)
	load := func(configFiles ...string) (endpoint string, ignore *bool, err error) {
		c, err := config.LoadSharedConfigProfile(ctx, profile, func(o *config.LoadSharedConfigOptions) {
			o.ConfigFiles = append([]string{}, configFiles...) // nil would be the default file
			o.CredentialsFiles = []string{cmp.Or(os.Getenv("AWS_SHARED_CREDENTIALS_FILE"), config.DefaultSharedCredentialsFilename())}
			o.Logger = logging.Nop{}
		})
		if err != nil {
			return "", nil, err
		}
		service, _, err := c.GetServiceBaseEndpoint(ctx, "S3")
		return cmp.Or(service, c.BaseEndpoint), c.IgnoreConfiguredEndpoints, err
	}
	// Alone, the credentials file may lack a section it refers to in the
	// config file: that is no error, and the two together decide.
	own, ownIgnore, err := load()
	if err != nil {
		own, ownIgnore = "", nil
	}
	merged, ignore, err := load(cmp.Or(os.Getenv("AWS_CONFIG_FILE"), config.DefaultSharedConfigFilename()))
	var missing config.SharedConfigProfileNotExistError
	if err != nil && !errors.As(err, &missing) { // a missing profile that was named fails with the credentials
		return "", false, &objhttp.CredentialError{Source: "AWS configuration", Err: err}
	}
	return cmp.Or(own, merged), aws.ToBool(cmp.Or(ownIgnore, ignore)), nil
}
