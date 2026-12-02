// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package gcs_test

import (
	"context"
	"fmt"
	"net/http"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/source"
)

// marker is the provider text the fake store's answers echo.
const marker = "provider-text-marker"

// TestPlacementFailureDetails: a failed Describe, wrapped by the caller,
// gives the answer's status, a class of the run report and its transience,
// and nothing of the provider's text.
func TestPlacementFailureDetails(t *testing.T) {
	for _, tc := range []struct {
		name   string
		answer func(http.ResponseWriter)
		want   source.PlacementFailure
	}{
		{"403", status(403), source.PlacementFailure{Status: 403, Class: source.FailureAccessDenied}},
		{"404", status(404), source.PlacementFailure{Status: 404, Class: source.FailureOther}},
		{"408", status(408), source.PlacementFailure{Status: 408, Class: source.FailureTimeout, Transient: true}},
		{"429", status(429), source.PlacementFailure{Status: 429, Class: source.FailureThrottle, Transient: true}},
		{"500", status(500), source.PlacementFailure{Status: 500, Class: source.FailureOther, Transient: true}},
		{"599", status(599), source.PlacementFailure{Status: 599, Class: source.FailureOther, Transient: true}},
		{"600", status(600), source.PlacementFailure{Status: 600, Class: source.FailureOther, Transient: true}},
		{"unexpected EOF", func(w http.ResponseWriter) {
			w.Header().Set("Content-Length", "1000")
			fmt.Fprint(w, `{"location":"`+marker)
		}, source.PlacementFailure{Class: source.FailureOther, Transient: true}},
	} {
		t.Run(tc.name, func(t *testing.T) {
			src := open(t, serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
				tc.answer(w)
			})), "example-bucket")
			_, err := src.Describe(t.Context())
			got, ok := source.PlacementFailureDetails(fmt.Errorf("caller: %w", err))
			if !ok || got != tc.want {
				t.Errorf("PlacementFailureDetails(%v) = %+v, %t, want %+v, true", err, got, ok, tc.want)
			}
			if strings.Contains(fmt.Sprintf("%#v", got), marker) {
				t.Errorf("details %#v hold the provider's text", got)
			}
		})
	}

	t.Run("context expiry", func(t *testing.T) {
		src := open(t, serve(t, http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
			t.Error("expired call sent a request")
		})), "example-bucket")
		ctx, cancel := context.WithDeadline(t.Context(), time.Time{})
		defer cancel()
		_, err := src.Describe(ctx)
		if got, ok := source.PlacementFailureDetails(fmt.Errorf("caller: %w", err)); ok {
			t.Errorf("PlacementFailureDetails(%v) = %+v, true, want false", err, got)
		}
	})
}

// status answers code with an error body that echoes provider text.
func status(code int) func(http.ResponseWriter) {
	return func(w http.ResponseWriter) {
		w.WriteHeader(code)
		fmt.Fprintf(w, `{"error":{"code":%d,"message":%q,"errors":[{"reason":%q}]}}`, code, marker, marker)
	}
}
