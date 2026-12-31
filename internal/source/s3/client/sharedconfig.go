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
// the credentials. An anonymous request takes the profile's from the config
// file alone (ownSettings).
func ConfiguredEndpoint(ctx context.Context, anonymous bool, profile, credentialsFile string) (endpoint, from string, err error) {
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
	var own string
	var ignored bool
	if ownSettings(anonymous, profile, credentialsFile) {
		c := readConfigFile()
		own, ignored = c.endpoint, c.ignoreEndpoints
	} else {
		own, ignored, err = profileEndpoint(ctx, profile, credentialsFile)
	}
	switch {
	case err != nil || ignored && os.Getenv(ignore) == "":
		return "", "", err
	case endpoint == "" && own != "":
		return own, "the profile's endpoint_url", nil
	}
	return endpoint, from, nil
}

// ownSettings reports whether swath reads the profile's settings itself
// (readConfigFile), and not the SDK: for an anonymous request, unless its
// caller names a profile or a credentials file to read, which the flags refuse
// beside --anonymous and the library does not.
func ownSettings(anonymous bool, profile, credentialsFile string) bool {
	return anonymous && profile == "" && credentialsFile == ""
}

// fileSettings are the settings of a profile that an anonymous request has a
// use for.
type fileSettings struct {
	region, endpoint string
	ignoreEndpoints  bool
}

// readConfigFile reads the settings of the environment's profile from the
// shared config file, and nothing else of it: no credential, and no other file.
// It cannot fail: a file or a profile that is not there sets nothing, and
// neither does a line that is no setting. The SDK's loader cannot be used, as it
// gives nothing of a profile whose credentials it finds incomplete, such as a
// role whose source_profile is in the credentials file.
func readConfigFile() fileSettings {
	text, err := os.ReadFile(cmp.Or(os.Getenv("AWS_CONFIG_FILE"), config.DefaultSharedConfigFilename()))
	if err != nil {
		return fileSettings{}
	}
	sections := configSections(string(text))
	name := cmp.Or(os.Getenv("AWS_PROFILE"), os.Getenv("AWS_DEFAULT_PROFILE"), config.DefaultSharedConfigProfile)
	p, ok := sections["profile "+name]
	if !ok && name == config.DefaultSharedConfigProfile {
		p = sections[name]
	}
	return fileSettings{region: p["region"], endpoint: cmp.Or(sections["services "+p["services"]]["s3.endpoint_url"], p["endpoint_url"]),
		ignoreEndpoints: strings.EqualFold(p["ignore_configured_endpoint_urls"], "true")}
}

// configSections are the settings of a config file by section and name, read as
// the SDK reads them. A setting indented below one with no value is that one's:
// its name is PARENT.NAME.
func configSections(text string) map[string]map[string]string {
	sections := map[string]map[string]string{}
	var section map[string]string // nil before the first header
	parent := ""
	for line := range strings.Lines(text) {
		header, _, _ := strings.Cut(strings.ReplaceAll(line, ";", "#"), "#")
		header = strings.TrimSpace(header)
		if header == "" {
			continue // blank, or a comment
		}
		if strings.HasPrefix(header, "[") && strings.HasSuffix(header, "]") {
			name := strings.Join(strings.Fields(header[1:len(header)-1]), " ")
			if sections[name] == nil {
				sections[name] = map[string]string{}
			}
			section, parent = sections[name], ""
			continue
		}
		setting := line
		for _, comment := range []string{" #", " ;", "\t#", "\t;"} {
			setting, _, _ = strings.Cut(setting, comment)
		}
		i := strings.IndexAny(setting, "=:")
		if i < 0 || section == nil {
			continue
		}
		name, value := strings.ToLower(strings.TrimSpace(setting[:i])), strings.TrimSpace(setting[i+1:])
		if n := len(value); n > 1 && value[0] == value[n-1] && (value[0] == '"' || value[0] == '\'') {
			value = value[1 : n-1]
		}
		switch {
		case parent != "" && (line[0] == ' ' || line[0] == '\t'):
			name = parent + "." + name
		case value == "":
			parent = name
		default:
			parent = ""
		}
		section[name] = value
	}
	return sections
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
