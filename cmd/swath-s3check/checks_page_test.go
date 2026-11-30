// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"net/http"
	"strings"
	"testing"
)

// TestMetadataSize: a listed Size that is not the object's length gives a
// client a wrong total it cannot detect: deviates silent, naming the key.
func TestMetadataSize(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(listAnswer(e, func(_ *http.Request, b []byte) []byte {
		return bytes.Replace(b, []byte("<Size>5</Size>"), []byte("<Size>6</Size>"), 1) // s5, "hello"
	}))
	res := e.check(t, "metadata")
	if res.Verdict != deviates || res.Severity != silent || len(res.Findings) != 1 || res.Findings[0] != `"s5": Size 6 for 5 bytes` {
		t.Errorf("got %s %s %q, want deviates silent: \"s5\": Size 6 for 5 bytes", res.Verdict, res.Severity, res.Findings)
	}
	e.f.setAnswer(nil)
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestPageShapeKeyCount: a KeyCount that does not count the page's entries
// is wrong but harmless to a listing: deviates minor.
func TestPageShapeKeyCount(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(listAnswer(e, func(r *http.Request, b []byte) []byte {
		if r.URL.Query().Get("max-keys") != "3" {
			return b
		}
		return bytes.Replace(b, []byte("<KeyCount>3</KeyCount>"), []byte("<KeyCount>2</KeyCount>"), 1)
	}))
	res := e.check(t, "page-shape")
	if f := strings.Join(res.Findings, " | "); res.Verdict != deviates || res.Severity != minor || !strings.Contains(f, "max-keys 3: page 1 KeyCount 2 for 3 entries") {
		t.Errorf("got %s %s %q, want deviates minor: max-keys 3: page 1 KeyCount 2 for 3 entries", res.Verdict, res.Severity, res.Findings)
	}
}
