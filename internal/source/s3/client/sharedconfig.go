// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"cmp"
	"context"
	"errors"
	"fmt"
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
// ignore_configured_endpoint_urls, turns all three off. A credentialsFile
// replaces the shared credentials file, as Config.CredentialsFile does for
// the credentials.
func ConfiguredEndpoint(ctx context.Context, profile, credentialsFile string) (endpoint, from string, err error) {
	const ignore = "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"
	if strings.EqualFold(os.Getenv(ignore), "true") {
		return "", "", nil
	}
	for _, v := range []string{"AWS_ENDPOINT_URL_S3", "AWS_ENDPOINT_URL"} {
		if endpoint = os.Getenv(v); endpoint != "" {
			from = v
			break
		}
	}
	if endpoint != "" && os.Getenv(ignore) != "" {
		return endpoint, from, nil // nothing the profile says counts
	}
	if credentialsFile != "" {
		if err := checkCredentialsFile(credentialsFile); err != nil {
			return "", "", err
		}
	}
	own, ignored, err := profileEndpoint(ctx, profile, credentialsFile)
	switch {
	case err != nil || ignored && os.Getenv(ignore) == "":
		return "", "", err
	case endpoint == "" && own != "":
		return own, "the profile's endpoint_url", nil
	}
	return endpoint, from, nil
}

// profileEndpoint returns the S3 endpoint the shared configuration files set
// for profile, and whether they say to ignore configured endpoints. The SDK
// reads the files, as it does for the credentials.
//
// Where both files hold the profile, the SDK (config v1.34.1) drops these
// settings of the credentials file, so that file is also read alone. If it
// cannot be, as its profile needs a section of the config file, and it may
// set an endpoint, that is an error: the listing would go to another store.
func profileEndpoint(ctx context.Context, profile, credentialsFile string) (endpoint string, ignored bool, err error) {
	profile = cmp.Or(profile, os.Getenv("AWS_PROFILE"), os.Getenv("AWS_DEFAULT_PROFILE"), config.DefaultSharedConfigProfile)
	configFile := cmp.Or(os.Getenv("AWS_CONFIG_FILE"), config.DefaultSharedConfigFilename())
	credentialsFile = cmp.Or(credentialsFile, os.Getenv("AWS_SHARED_CREDENTIALS_FILE"), config.DefaultSharedCredentialsFilename())
	load := func(configFiles, credentialsFiles []string) (service string, c config.SharedConfig, err error) {
		c, err = config.LoadSharedConfigProfile(ctx, profile, func(o *config.LoadSharedConfigOptions) {
			o.ConfigFiles, o.CredentialsFiles = configFiles, credentialsFiles
			o.Logger = logging.Nop{}
		})
		if err == nil {
			service, _, err = c.GetServiceBaseEndpoint(ctx, "S3")
		}
		return service, c, err
	}
	absent := func(err error) bool { // not of a profile that this one names
		var e config.SharedConfigProfileNotExistError
		return errors.As(err, &e) && e.Profile == profile
	}
	none := []string{} // nil would be the default file
	service, both, err := load([]string{configFile}, []string{credentialsFile})
	if err != nil && !absent(err) { // a missing profile that was named fails with the credentials
		return "", false, &objhttp.CredentialError{Source: "AWS configuration", Err: err}
	}
	ownService, own, ownErr := load(none, []string{credentialsFile})
	unread := own.ServicesSectionName != "" && own.Services.ServiceValues == nil
	if ownErr != nil && !absent(ownErr) {
		unread = setsEndpoint(credentialsFile, profile)
	}
	if unread {
		if _, _, err := load([]string{configFile}, none); !absent(err) {
			return "", false, &objhttp.CredentialError{Source: "AWS configuration", Err: fmt.Errorf("profile %q is in both files, and the credentials file's needs a section of the config file, "+
				"so its endpoint cannot be read: move endpoint_url and services to the config file, or give --endpoint-url", profile)}
		}
	}
	return cmp.Or(ownService, service, own.BaseEndpoint, both.BaseEndpoint),
		aws.ToBool(cmp.Or(own.IgnoreConfiguredEndpoints, both.IgnoreConfiguredEndpoints)), nil
}

// setsEndpoint reports whether profile's section of a credentials file has a
// setting that profileEndpoint reads, for a file the SDK does not load alone.
func setsEndpoint(file, profile string) bool {
	text, err := os.ReadFile(file)
	if err != nil {
		return true
	}
	in := false
	for line := range strings.Lines(string(text)) {
		header, _, _ := strings.Cut(strings.ReplaceAll(line, ";", "#"), "#")
		if header = strings.TrimSpace(header); strings.HasPrefix(header, "[") && strings.HasSuffix(header, "]") {
			in = strings.EqualFold(strings.TrimSpace(strings.Trim(header, "[]")), profile)
			continue
		}
		key, _, _ := strings.Cut(strings.ReplaceAll(line, ":", "="), "=")
		switch strings.ToLower(strings.TrimSpace(key)) {
		case "endpoint_url", "services", "ignore_configured_endpoint_urls":
			if in {
				return true
			}
		}
	}
	return false
}
