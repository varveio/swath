// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"net/url"
	"regexp"
	"strings"
	"testing"
)

// TestEncodedTokenScrubbed: a session token holds +, / and =, so a store
// that echoes it under encoding-type=url (in a <Key>, a marker) sends it
// percent-encoded, where a match of its raw spelling finds nothing. Every
// spelling of known signing material is scrubbed.
func TestEncodedTokenScrubbed(t *testing.T) {
	const token = "IQoJb3JpZ2luX2Vj+EXAMPLE/SESSION=TOKEN+0123456789=="
	scrub := scrubber(secretsOf(token), nil)
	lowerHex := regexp.MustCompile(`%[0-9A-F]{2}`).ReplaceAllStringFunc(url.QueryEscape(token), strings.ToLower)
	for _, spelled := range []string{token, url.QueryEscape(token), url.PathEscape(token), lowerHex} {
		body := "<Key>prefix/" + spelled + "</Key>"
		if got := string(scrub([]byte(body))); strings.Contains(got, "EXAMPLE") {
			t.Errorf("%q survives as %q", spelled, got)
		}
	}
}
