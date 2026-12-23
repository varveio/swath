// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"cmp"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"strings"

	"github.com/aws/aws-sdk-go-v2/config"

	"github.com/varveio/swath/internal/source/objhttp"
)

// ConfiguredEndpoint is the S3 endpoint the AWS settings give a source for
// which no flag does, and what gives it (for a refusal): AWS_ENDPOINT_URL_S3,
// else AWS_ENDPOINT_URL, else the profile's (profileEndpoint). It is "" with
// AWS_IGNORE_CONFIGURED_ENDPOINT_URLS true, or where that is not set the
// profile's ignore_configured_endpoint_urls.
func ConfiguredEndpoint(profile string) (endpoint, from string, err error) {
	const ignore = "AWS_IGNORE_CONFIGURED_ENDPOINT_URLS"
	if strings.EqualFold(os.Getenv(ignore), "true") {
		return "", "", nil
	}
	own, ignored, err := profileEndpoint(profile)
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

// profileEndpoint is the S3 endpoint the shared configuration sets for
// profile ("": AWS_PROFILE's, else AWS_DEFAULT_PROFILE's, else default), as
// the AWS CLI reads it: endpoint_url under s3 in the services section the
// profile names, else the profile's own, a setting of the credentials file
// before the config file's; "" when it sets none, or is not there (loading
// the credentials then fails, where one was named). ignored is its
// ignore_configured_endpoint_urls.
//
// It reads the two files itself. The SDK (config v1.34.1) drops the
// credentials file's endpoint settings where both files hold the profile,
// and loads none of them where a credential setting beside them does not
// load; and it passes over a section header it cannot read, giving that
// section's settings to the one before. A file like that, or one a variable
// names that cannot be read, is a *objhttp.CredentialError: the listing
// would go to another store.
func profileEndpoint(profile string) (endpoint string, ignored bool, err error) {
	profile = cmp.Or(profile, os.Getenv("AWS_PROFILE"), os.Getenv("AWS_DEFAULT_PROFILE"), config.DefaultSharedConfigProfile)
	conf, err := readShared("AWS_CONFIG_FILE", config.DefaultSharedConfigFilename())
	if err != nil {
		return "", false, err
	}
	cred, err := readShared("AWS_SHARED_CREDENTIALS_FILE", config.DefaultSharedCredentialsFilename())
	if err != nil {
		return "", false, err
	}
	inConf := conf["profile "+profile]
	if inConf == nil && strings.EqualFold(profile, config.DefaultSharedConfigProfile) {
		inConf = conf[profile] // the one profile a config file may name bare
	}
	get := func(name string) string { return cmp.Or(cred[profile][name], inConf[name]) }
	if s := get("services"); s != "" {
		endpoint = cmp.Or(conf["services "+s]["s3.endpoint_url"], cred["services "+s]["s3.endpoint_url"])
	}
	return cmp.Or(endpoint, get("endpoint_url")), strings.EqualFold(get("ignore_configured_endpoint_urls"), "true"), nil
}

// readShared is the sections of the shared configuration file variable
// names, else of the one at path; none when it is not there. The default
// one may also be out of reach (another user's home), as for the SDK.
func readShared(variable, path string) (map[string]map[string]string, error) {
	named := os.Getenv(variable)
	path = cmp.Or(named, path)
	b, err := os.ReadFile(path)
	switch {
	case err != nil && (named == "" || errors.Is(err, fs.ErrNotExist)):
		return nil, nil
	case err != nil:
		return nil, &objhttp.CredentialError{Source: "AWS configuration", Err: fmt.Errorf("%s: %w", variable, err)}
	}
	sections, line := parseShared(string(b))
	if line > 0 {
		return nil, &objhttp.CredentialError{Source: "AWS configuration", Err: fmt.Errorf("%s:%d: a section header without its closing ]", path, line)}
	}
	return sections, nil
}

// parseShared reads a shared configuration file's text by the SDK's rules
// (config/internal/ini): sections by header ("profile a", "services b",
// "default"), a repeated one going on from the first; names in lower case;
// an indented line under a name without a value is that name's own setting
// (s3.endpoint_url); comments are whole lines, or follow a space, but not
// after such a setting. bad is the first line that opens a section header
// and does not close it, 0 when there is none.
func parseShared(text string) (sections map[string]map[string]string, bad int) {
	const space = " \t"
	sections = map[string]map[string]string{}
	var section map[string]string // nil: before any, where settings are dropped
	var parent string             // the last setting not indented, if it has no value
	for i, line := range strings.Split(text, "\n") {
		line = strings.TrimSuffix(line, "\r")
		trimmed := strings.TrimLeft(line, space)
		if strings.TrimSpace(line) == "" || trimmed[0] == '#' || trimmed[0] == ';' {
			continue
		}
		indented := len(trimmed) < len(line)
		if trimmed[0] == '[' {
			head := trimmed
			if c := strings.IndexAny(head, "#;"); c >= 0 {
				head = head[:c]
			}
			head = strings.TrimSpace(head)
			if strings.HasSuffix(head, "]") {
				name := strings.TrimSpace(head[1 : len(head)-1])
				if j := strings.IndexAny(name, space); j > 0 {
					name = name[:j] + " " + strings.TrimLeft(name[j:], space)
				}
				if sections[name] == nil {
					sections[name] = map[string]string{}
				}
				section, parent = sections[name], ""
				continue
			}
			if !indented {
				return nil, i + 1
			}
		}
		if !indented || parent == "" {
			for _, c := range []string{" #", " ;", "\t#", "\t;"} {
				trimmed, _, _ = strings.Cut(trimmed, c)
			}
		}
		at := strings.IndexAny(trimmed, "=:")
		if at < 0 || section == nil {
			continue
		}
		name, value := strings.ToLower(strings.TrimSpace(trimmed[:at])), unquoted(strings.TrimSpace(trimmed[at+1:]))
		switch {
		case indented && parent != "":
			section[parent+"."+name] = value
			continue
		case value == "":
			parent = name
		default:
			parent = ""
		}
		section[name] = value
	}
	return sections, 0
}

// unquoted is s without the pair of quotes around it.
func unquoted(s string) string {
	if n := len(s); n >= 2 && s[0] == s[n-1] && (s[0] == '"' || s[0] == '\'') {
		return s[1 : n-1]
	}
	return s
}
