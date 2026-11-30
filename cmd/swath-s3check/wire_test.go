// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net/http"
	"strings"
	"testing"
)

// TestTransportErrorURL: Go's HTTP client names the request's URL in a
// transport error, query and all, percent-encoded, where the scrubber's
// raw-text match cannot find a token holding + or /. The error must not
// carry the query.
func TestTransportErrorURL(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		c, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			c.Close()
		}
		return true
	})
	const token = "SeCrEt+tok/en=="
	_, err := e.stores[bucketStore].send(context.Background(), &request{Method: http.MethodGet, Query: [][2]string{{"list-type", "2"}, {"continuation-token", token}}})
	if err == nil {
		t.Fatal("a closed connection answered")
	}
	if strings.Contains(err.Error(), "SeCrEt") {
		t.Errorf("the transport error carries the query: %v", err)
	}
}
