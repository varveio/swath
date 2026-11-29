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

// TestPlantFailures: a fixture write the store did not acknowledge (a 500,
// a 200 with an <Error> body, throttling that never ends) stored nothing
// the check can judge, and refused no key: the check is an error, never
// conforms or skipped.
func TestPlantFailures(t *testing.T) {
	defer func(p time.Duration) { patience = p }(patience)
	patience = 200 * time.Millisecond
	for _, c := range []struct {
		name   string
		answer func(w http.ResponseWriter)
	}{
		{"500", func(w http.ResponseWriter) { xmlError(w, 500, "InternalError") }},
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
