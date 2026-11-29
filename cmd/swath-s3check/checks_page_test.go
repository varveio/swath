// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"net/http"
	"strings"
	"testing"
)

// TestMaxKeysCapContinuation: a continuation page over 1,000 keys (here
// the store answers it with the whole fixture again) is the deviation, as
// a first page over 1,000 is.
func TestMaxKeysCapContinuation(t *testing.T) {
	e := newEnv(t, quirks{tigrisMaxKeys: true})
	over := false
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodGet || key != "" || r.URL.Query().Get("list-type") != "2" {
			return false
		}
		q := r.URL.Query()
		if q.Get("continuation-token") == "" {
			q.Set("max-keys", "1000")
		} else {
			q.Del("continuation-token")
		}
		r.URL.RawQuery = q.Encode()
		rec := e.f.serve(r, key)
		if bytes.Count(rec.Body.Bytes(), []byte("<Contents>")) > 1000 {
			over = true
		}
		w.WriteHeader(rec.Code)
		w.Write(rec.Body.Bytes())
		return true
	})
	res := e.check(t, "max-keys-cap")
	if !over {
		t.Fatal("no continuation page over 1,000 keys was sent")
	}
	found := false
	for _, f := range res.Findings {
		found = found || strings.Contains(f, "page 2 holds 1001 keys")
	}
	if !found {
		t.Errorf("the page over the cap is not named: %s %v", res.Verdict, res.Findings)
	}
}
