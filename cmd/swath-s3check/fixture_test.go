// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"
)

// TestPlantFailures: a fixture write the store did not acknowledge (a 200
// with an <Error> body, throttling that never ends) stored nothing the
// check can judge, and refused no key: the check is an error, never
// conforms or skipped.
func TestPlantFailures(t *testing.T) {
	defer func(p time.Duration) { patience = p }(patience)
	patience = 200 * time.Millisecond
	for _, c := range []struct {
		name   string
		answer func(w http.ResponseWriter)
	}{
		{"200 <Error>", func(w http.ResponseWriter) { fmt.Fprint(w, "<Error><Code>InternalError</Code></Error>") }},
		{"throttled", func(w http.ResponseWriter) { xmlError(w, 429, "SlowDown") }},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				if r.Method == http.MethodPut && strings.Contains(key, "/order-prefix-key/") {
					c.answer(w)
					return true
				}
				return false
			})
			if res := e.check(t, "order-prefix-key"); res.Verdict != failed {
				t.Errorf("%s: %s %v %s", c.name, res.Verdict, res.Findings, res.Error)
			}
		})
	}
}

// TestPlantServerErrorRefuses: a store that answers a fixture key with a
// server error however long the plant backs off (SeaweedFS 4.55: 503
// ServiceUnavailable for a 1,024-byte key; versitygw 1.11: 500) does not
// take that key. The check is skipped, naming the key, as for a 4xx
// refusal, and is no error of the run.
func TestPlantServerErrorRefuses(t *testing.T) {
	defer func(p time.Duration) { patience = p }(patience)
	patience = 200 * time.Millisecond
	for _, c := range []struct {
		status int
		code   string
	}{{503, "ServiceUnavailable"}, {500, "InternalError"}} {
		t.Run(c.code, func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				if r.Method == http.MethodPut && len(key) >= 1024 {
					xmlError(w, c.status, c.code)
					return true
				}
				return false
			})
			res := e.check(t, "long-key-bounds")
			if res.Verdict != skipped || !strings.Contains(res.Error, fmt.Sprintf("%d %s", c.status, c.code)) {
				t.Errorf("got %s %q, want skipped naming the %d", res.Verdict, res.Error, c.status)
			}
			if code := exit([]*result{res}, nil, false); code != 0 {
				t.Errorf("exit %d, want 0", code)
			}
			e.f.setAnswer(nil)
			e.assertNothingLeft(t, e.cleanup(t))
		})
	}
}
