// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"strings"
	"testing"

	"github.com/varveio/swath/internal/source/keyrange"
)

// TestSafeBoundIsSwaths: the tool's copy of the bound rule agrees with
// swath's (keyrange.SafeKey), scalar by scalar, so no check sends a bound
// swath would not.
func TestSafeBoundIsSwaths(t *testing.T) {
	for r := rune(0); r <= 0x10FFFF; r++ {
		if r >= 0xD800 && r <= 0xDFFF {
			continue
		}
		s := "k" + string(r)
		if safeBound(s) != keyrange.SafeKey(s) {
			t.Fatalf("U+%04X: safeBound %v, keyrange.SafeKey %v", r, safeBound(s), keyrange.SafeKey(s))
		}
	}
	for _, s := range []string{"\xff", "a\xc3", ""} {
		if safeBound(s) != keyrange.SafeKey(s) {
			t.Errorf("%q: safeBound %v, keyrange.SafeKey %v", s, safeBound(s), keyrange.SafeKey(s))
		}
	}
}

// TestEscape: keys and query values are sent percent-encoded byte by byte,
// a space as %20 and + as %2B, '/' kept only in a path.
func TestEscape(t *testing.T) {
	for in, want := range map[[2]string]string{
		{"a b+c", "q"}:      "a%20b%2Bc",
		{"a/b", "path"}:     "a/b",
		{"a/b", "q"}:        "a%2Fb",
		{"é\x01\xff~", "q"}: "%C3%A9%01%FF~",
		{"A-Z_a.z~09", "q"}: "A-Z_a.z~09",
		{"%41", "path"}:     "%2541",
	} {
		if got := escape(in[0], in[1] == "path"); got != want {
			t.Errorf("escape(%q, %s) = %q, want %q", in[0], in[1], got, want)
		}
	}
}

// TestScrubber: a recorded body keeps no signing echo, owner id, access
// key id or account id.
func TestScrubber(t *testing.T) {
	body := `<Error><Code>SignatureDoesNotMatch</Code><AWSAccessKeyId>` + canary + `</AWSAccessKeyId>` +
		`<StringToSign>AWS4-HMAC-SHA256 x</StringToSign><CanonicalRequest>GET /b</CanonicalRequest>` +
		`<Owner><ID>0123abcd</ID><DisplayName>me</DisplayName></Owner>` +
		`<Message>bucket at 0123456789abcdef0123456789abcdef.r2 for ` + canary + `</Message></Error>`
	e := scrubber(canary, []string{"0123456789abcdef0123456789abcdef"})(exchange{Body: body})
	for _, leak := range []string{canary, "AWS4-HMAC", "GET /b", "0123abcd", ">me<", "0123456789abcdef0123456789abcdef"} {
		if strings.Contains(e.Body, leak) {
			t.Errorf("%q survives: %s", leak, e.Body)
		}
	}
	if !strings.Contains(e.Body, "SignatureDoesNotMatch") {
		t.Errorf("the error code was scrubbed too: %s", e.Body)
	}
	if got := redactHost("https", "0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com", false); got != "https://ACCOUNT.r2.cloudflarestorage.com" {
		t.Errorf("redactHost: %s", got)
	}
}

// TestRunRoot: a run's prefix is fresh and under -prefix; an empty or
// file-like -prefix is refused.
func TestRunRoot(t *testing.T) {
	for _, p := range []string{"", "s3compat"} {
		if _, err := runRoot(p, nowForTest, 1); err == nil {
			t.Errorf("-prefix %q accepted", p)
		}
	}
	if r, _ := runRoot("s3compat/", nowForTest, 0xbeef); r != "s3compat/20261129T120000Z-beef/" {
		t.Errorf("runRoot: %q", r)
	}
}
