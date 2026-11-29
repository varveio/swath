// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestConditionalPutRefusedButWritten: on a versioned bucket, a store that
// writes If-None-Match: * over an existing key but answers 412 has made a
// version the journal records as refused. The cleanup must still find it.
func TestConditionalPutRefusedButWritten(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.mu.Lock()
	e.f.buckets["bkt"].versioned = true
	e.f.mu.Unlock()
	puts := 0
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodPut || !strings.HasSuffix(key, "/c") {
			return false
		}
		if puts++; puts != 2 { // the second PUT is If-None-Match: * on the existing key
			return false
		}
		plain := r.Clone(r.Context())
		plain.Header.Del("If-None-Match")
		e.f.handle(httptest.NewRecorder(), plain, "bkt", key)
		xmlError(w, 412, "PreconditionFailed")
		return true
	})
	if res := e.check(t, "conditional-put"); res.Verdict != deviates {
		t.Errorf("a refused write that wrote: %s %v", res.Verdict, res.Findings)
	}
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestConditionalPutOperational: a throttled or refused-credentials answer
// to a conditional PUT says nothing about conditional writes. It is an
// error, never a deviation.
func TestConditionalPutOperational(t *testing.T) {
	for _, c := range []struct {
		status int
		code   string
	}{{429, "TooManyRequests"}, {503, "SlowDown"}, {400, "SlowDown"}, {403, "AccessDenied"}, {400, "ExpiredToken"}} {
		t.Run(c.code, func(t *testing.T) {
			e := newEnv(t, quirks{})
			puts := 0
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				if r.Method != http.MethodPut || !strings.HasSuffix(key, "/c") {
					return false
				}
				if puts++; puts < 2 {
					return false
				}
				xmlError(w, c.status, c.code)
				return true
			})
			if res := e.check(t, "conditional-put"); res.Verdict == deviates {
				t.Errorf("%d %s judged a deviation: %v", c.status, c.code, res.Findings)
			}
		})
	}
}
