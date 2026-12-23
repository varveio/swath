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
	inConf, ok := conf["profile "+profile]
	if !ok && strings.EqualFold(profile, config.DefaultSharedConfigProfile) {
		inConf = conf[profile] // the one profile a config file may name bare
	}
	get := func(name string) string { return cmp.Or(cred[profile][name].text, inConf[name].text) }
	if s := get("services"); s != "" {
		services, ok := conf["services "+s]
		if !ok {
			services = cred["services "+s] // as the SDK, not the CLI, takes it
		}
		endpoint = services["s3"].under["endpoint_url"]
	}
	return cmp.Or(endpoint, get("endpoint_url")), strings.EqualFold(get("ignore_configured_endpoint_urls"), "true"), nil
}

// readShared is the sections of the shared configuration file variable
// names, else of the one at path; none when it is not there. The default
// one may also be out of reach (another user's home), as for the SDK.
func readShared(variable, path string) (map[string]section, error) {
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

// section is a shared configuration section's settings, by name in lower
// case.
type section map[string]setting

// setting is a value: its text, or where that is empty the settings indented
// under it.
type setting struct {
	text  string
	under map[string]string
}

const lineSpace = " \t"

// parseShared reads a shared configuration file's text as the SDK does
// (config/internal/ini; TestParseSharedAsSDK compares the two): sections by
// header ("profile a", "services b", "default"), a repeated one going on from
// the first; a line that is not indented is a setting; an indented one is a
// setting under the last one when that has no text, else a setting of the
// section too, or without a = or : the next line of the last one's text.
//
// Unlike the SDK it does not pass over a header that is not closed: bad is
// the first line that has one, 0 when there is none.
func parseShared(text string) (sections map[string]section, bad int) {
	sections = map[string]section{}
	var in section // nil: before any, where settings are dropped
	var last string
	for i, line := range strings.Split(text, "\n") {
		line = strings.TrimSuffix(line, "\r")
		start := strings.TrimLeft(line, lineSpace)
		if strings.TrimSpace(line) == "" || start[0] == '#' || start[0] == ';' {
			continue
		}
		head, _, _ := strings.Cut(line, "#")
		head, _, _ = strings.Cut(head, ";")
		head = strings.TrimSpace(head)
		if len(head) > 1 && head[0] == '[' && strings.HasSuffix(head, "]") {
			name := strings.TrimSpace(head[1 : len(head)-1])
			if j := strings.IndexAny(name, lineSpace); j > 0 {
				name = name[:j] + " " + strings.TrimLeft(name[j:], lineSpace)
			}
			if sections[name] == nil {
				sections[name] = section{}
			}
			in, last = sections[name], ""
			if name == "" {
				in = nil
			}
			continue
		}
		indented := len(start) < len(line)
		// Indented with a ] it is a command's text: [ -r f ] && cmd.
		if strings.HasPrefix(head, "[") && !(indented && strings.Contains(line, "]")) {
			return nil, i + 1
		}
		if in == nil {
			continue
		}
		if !indented {
			start = strings.TrimRight(uncommented(start), lineSpace)
		}
		at := strings.IndexAny(start, "=:")
		if at < 0 {
			if v := in[last]; indented && last != "" && v.text != "" {
				v.text += "\n" + start
				in[last] = v
			}
			continue
		}
		name, value := strings.ToLower(strings.TrimSpace(start[:at])), unquoted(strings.TrimSpace(start[at+1:]))
		if indented {
			if v := in[last]; last != "" && v.text == "" {
				if v.under == nil {
					v.under = map[string]string{}
				}
				v.under[name] = value
				in[last] = v
				continue
			}
			value = strings.TrimSpace(uncommented(value))
		}
		in[name], last = setting{text: value}, name
	}
	return sections, 0
}

// uncommented is s up to a comment, which a space comes before.
func uncommented(s string) string {
	for _, c := range []string{" #", " ;", "\t#", "\t;"} {
		s, _, _ = strings.Cut(s, c)
	}
	return s
}

// unquoted is s without the pair of quotes around it.
func unquoted(s string) string {
	if n := len(s); n >= 2 && s[0] == s[n-1] && (s[0] == '"' || s[0] == '\'') {
		return s[1 : n-1]
	}
	return s
}
