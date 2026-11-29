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

// TestPlantEmbeddedError: a PUT answered 200 with an <Error> body stored
// nothing; a check on that fixture is an error, never conforms.
func TestPlantEmbeddedError(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut && strings.Contains(key, "/order-prefix-key/") {
			fmt.Fprint(w, "<Error><Code>InternalError</Code></Error>")
			return true
		}
		return false
	})
	if res := e.check(t, "order-prefix-key"); res.Verdict != failed {
		t.Errorf("order-prefix-key on PUTs answered 200 <Error>: %s %v %s", res.Verdict, res.Findings, res.Error)
	}
}

// TestPlantThrottledForever: throttling that never ends is no refusal of
// a key: the check is an error, not skipped.
func TestPlantThrottledForever(t *testing.T) {
	defer func(p time.Duration) { patience = p }(patience)
	patience = 200 * time.Millisecond
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut {
			xmlError(w, 429, "SlowDown")
			return true
		}
		return false
	})
	if res := e.check(t, "order-prefix-key"); res.Verdict != failed {
		t.Errorf("order-prefix-key on a store that throttles every PUT: %s %v %s", res.Verdict, res.Findings, res.Error)
	}
}
