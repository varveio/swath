// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"net/http"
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
