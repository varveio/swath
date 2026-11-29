// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"net/http"
	"strings"
	"testing"
)

// TestLongKeyBoundsOperational: a 429, SlowDown or refused credentials on
// the 1,024-byte bound is the store asking for less or refusing the
// caller, not a refused bound. It is an error, never a deviation.
func TestLongKeyBoundsOperational(t *testing.T) {
	for _, c := range []struct {
		status int
		code   string
	}{{429, "TooManyRequests"}, {400, "SlowDown"}, {403, "AccessDenied"}, {400, "ExpiredToken"}} {
		t.Run(c.code, func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				if r.Method != http.MethodGet || key != "" || !strings.Contains(r.URL.RawQuery, "long-key-bounds") {
					return false
				}
				xmlError(w, c.status, c.code)
				return true
			})
			if res := e.check(t, "long-key-bounds"); res.Verdict == deviates {
				t.Errorf("%d %s judged a deviation: %v", c.status, c.code, res.Findings)
			}
		})
	}
}
