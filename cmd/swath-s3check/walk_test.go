// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"strings"
	"testing"
)

// walkCheck lists the check's prefix to its end, and nothing else.
var walkCheck = check{id: "walk", run: func(t *checkRun) error {
	_, _, err := t.walk(listQuery{Prefix: t.prefix})
	if errors.Is(err, errStopped) {
		return nil // recorded
	}
	return err
}}

// listAnswer passes ListObjectsV2 requests through the fake and lets edit
// change the answer; other requests go to the fake as they are.
func listAnswer(e *env, edit func(r *http.Request, body []byte) []byte) func(w http.ResponseWriter, r *http.Request, key string) bool {
	return func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodGet || key != "" || r.URL.Query().Get("list-type") != "2" {
			return false
		}
		rec := e.f.serve(r, key)
		w.WriteHeader(rec.Code)
		w.Write(edit(r, rec.Body.Bytes()))
		return true
	}
}

// TestFinalPageWithToken: a page that says it is final but carries a
// continuation token is inconsistent. A client that follows IsTruncated
// stops; one that follows the token goes on. Neither is told the truth, so
// the walk stops on it rather than certify the listing.
func TestFinalPageWithToken(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(listAnswer(e, func(_ *http.Request, b []byte) []byte {
		return bytes.Replace(b, []byte("<IsTruncated>false</IsTruncated>"),
			[]byte("<IsTruncated>false</IsTruncated><NextContinuationToken>more</NextContinuationToken>"), 1)
	}))
	res := e.r.run(context.Background(), []check{walkCheck})[0]
	if res.Verdict != deviates || res.Severity != stop {
		t.Errorf("got %s %s %v, want deviates stop", res.Verdict, res.Severity, res.Findings)
	}
}

// TestNotXMLForbiddenReference: a listing answered 200 whose token is a
// character reference to a character XML 1.0 forbids beyond the C0
// controls (U+FFFF) is the store's: a stop, not an error of the check.
func TestNotXMLForbiddenReference(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(listAnswer(e, func(_ *http.Request, b []byte) []byte {
		return bytes.Replace(b, []byte("<IsTruncated>false</IsTruncated>"),
			[]byte("<IsTruncated>true</IsTruncated><NextContinuationToken>q&#65535;</NextContinuationToken>"), 1)
	}))
	res := e.r.run(context.Background(), []check{walkCheck})[0]
	if res.Verdict != deviates || res.Severity != stop || !strings.Contains(strings.Join(res.Findings, " "), "NextContinuationToken") {
		t.Errorf("got %s %s %v %q, want deviates stop naming NextContinuationToken", res.Verdict, res.Severity, res.Findings, res.Error)
	}
}

// TestUndecodableEscape: a listing that says EncodingType url but holds an
// escape that does not decode (here the key a% sent as a raw %, or a
// versions listing's key) cannot be read by a client that decodes as the AWS SDKs
// do. That is the store's fault, visible to the client: deviates stop,
// exit 1, naming the element, never an error of the run.
func TestUndecodableEscape(t *testing.T) {
	for _, c := range []struct{ id, from, to string }{
		{"encoding-roundtrip", "%2Fa%25</Key>", "%2Fa%</Key>"}, // the key a%
		{"bounds-special", "%2Fa%25</Key>", "%2Fa%</Key>"},
		{"versions-order", "%2Fx%01</Key>", "%2Fx%</Key>"}, // the key x\x01
	} {
		t.Run(c.id, func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				if r.Method != http.MethodGet || key != "" || r.URL.Query().Get("list-type") != "2" && !r.URL.Query().Has("versions") {
					return false
				}
				rec := e.f.serve(r, key)
				w.WriteHeader(rec.Code)
				w.Write(bytes.ReplaceAll(rec.Body.Bytes(), []byte(c.from), []byte(c.to)))
				return true
			})
			res := e.check(t, c.id)
			if f := strings.Join(res.Findings, " | "); res.Verdict != deviates || res.Severity != stop || res.Error != "" || !strings.Contains(f, "<Key>") || !strings.Contains(f, "does not decode") {
				t.Errorf("got %s %s %q %q, want deviates stop naming <Key>", res.Verdict, res.Severity, res.Findings, res.Error)
			}
			if code := exit([]*result{res}, nil, false); code != 1 {
				t.Errorf("exit %d, want 1", code)
			}
			e.f.setAnswer(nil)
			e.cleanup(t)
		})
	}
}

// endless answers every listing with an empty, truncated page whose token
// is token(n) for the n-th listing.
func endless(token func(n int) string) func(w http.ResponseWriter, r *http.Request, key string) bool {
	n := 0
	return func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodGet || key != "" || r.URL.Query().Get("list-type") != "2" {
			return false
		}
		n++
		fmt.Fprintf(w, "<ListBucketResult><IsTruncated>true</IsTruncated><NextContinuationToken>%s</NextContinuationToken></ListBucketResult>", token(n))
		return true
	}
}

// TestRepeatedToken: a page whose token the walk has already followed
// (Tigris, versitygw and LocalStack 3.8 send one) would make a client that
// follows tokens list the same pages forever. A client can see it: the walk
// stops on the second page with a stop naming it, not at the page limit.
func TestRepeatedToken(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(endless(func(int) string { return "same" }))
	res := e.r.run(context.Background(), []check{walkCheck})[0]
	if res.Verdict != deviates || res.Severity != stop || len(res.Findings) != 1 || res.Findings[0] != "page 2 returns a continuation token already followed" {
		t.Errorf("got %s %s %q, want deviates stop: page 2 returns a continuation token already followed", res.Verdict, res.Severity, res.Findings)
	}
	if res.Requests != 2 {
		t.Errorf("%d listings, want 2", res.Requests)
	}
}

// TestPageLimit: a store that never ends a listing, each page with a new
// token, is a finding at pageLimit pages, not a hang of the tool.
func TestPageLimit(t *testing.T) {
	t.Parallel()
	e := newEnv(t, quirks{})
	e.f.setAnswer(endless(func(n int) string { return fmt.Sprintf("t%d", n) }))
	res := e.r.run(context.Background(), []check{walkCheck})[0]
	want := fmt.Sprintf("the listing did not end within %d pages", pageLimit)
	if res.Verdict != deviates || res.Severity != stop || len(res.Findings) != 1 || res.Findings[0] != want {
		t.Errorf("got %s %s %q, want deviates stop: %s", res.Verdict, res.Severity, res.Findings, want)
	}
	if res.Requests != pageLimit {
		t.Errorf("%d listings, want %d", res.Requests, pageLimit)
	}
}
