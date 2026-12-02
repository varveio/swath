// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source_test

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net"
	"testing"
	"time"

	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

// TestPlacementFailureDetailsWithoutAnswer: a placement failure that had no
// answer gives status 0 through wrapping, and keeps its class sentinel and
// its DNS flags; any other error, an observer's included, gives false.
func TestPlacementFailureDetailsWithoutAnswer(t *testing.T) {
	expired, cancel := context.WithDeadline(context.Background(), time.Time{})
	defer cancel()
	timeout := objhttp.Timeout(expired, context.Background(), time.Second, expired.Err())
	dns := &net.DNSError{IsNotFound: true, Name: "bucket.example", Err: "no such host"}

	for _, tc := range []struct {
		name string
		err  error
		want source.PlacementFailure
		ok   bool
	}{
		{"timeout", objhttp.PlacementError(timeout, "GCS"), source.PlacementFailure{Class: source.FailureTimeout, Transient: true}, true},
		{"unexpected EOF", objhttp.PlacementError(io.ErrUnexpectedEOF, "S3"), source.PlacementFailure{Class: source.FailureOther, Transient: true}, true},
		{"permanent DNS", objhttp.PlacementError(dns, "S3"), source.PlacementFailure{Class: source.FailureOther, Transient: true}, true},
		{"unknown class", objhttp.PlacementError(&objhttp.Failure{Status: 418, Class: "teapot", Cause: dns}, "S3"), source.PlacementFailure{Status: 418, Class: source.FailureOther}, true},
		{"observer attempt", objhttp.AttemptError(&objhttp.Failure{Status: 403, Class: objhttp.ClassAccessDenied, Cause: dns}, "S3"), source.PlacementFailure{}, false},
		{"other error", fmt.Errorf("%w: example", listing.ErrUnavailable), source.PlacementFailure{}, false},
	} {
		t.Run(tc.name, func(t *testing.T) {
			wrapped := fmt.Errorf("caller: %w", tc.err)
			if got, ok := source.PlacementFailureDetails(wrapped); got != tc.want || ok != tc.ok {
				t.Errorf("PlacementFailureDetails(%v) = %+v, %t, want %+v, %t", wrapped, got, ok, tc.want, tc.ok)
			}
		})
	}

	err := fmt.Errorf("caller: %w", objhttp.PlacementError(dns, "S3"))
	var kept *net.DNSError
	if !errors.Is(err, listing.ErrUnavailable) || !errors.As(err, &kept) || !kept.IsNotFound || kept.Name != "" {
		t.Errorf("wrapped DNS placement failure %v lost its class or DNS flags: %#v", err, kept)
	}
}

// TestFailureClasses: each class objhttp labels a failure with is a
// FailureClass of the same name.
func TestFailureClasses(t *testing.T) {
	for _, class := range []objhttp.Class{
		objhttp.ClassAuth, objhttp.ClassAccessDenied, objhttp.ClassThrottle, objhttp.ClassTimeout, objhttp.ClassParse,
		objhttp.ClassUnsupported, objhttp.ClassNotFound, objhttp.ClassRegionRedirect, objhttp.ClassOther,
	} {
		got, ok := source.PlacementFailureDetails(objhttp.PlacementError(&objhttp.Failure{Status: 400, Class: class}, "S3"))
		if !ok || string(got.Class) != string(class) {
			t.Errorf("class %q gives %+v, %t", class, got, ok)
		}
	}
}
