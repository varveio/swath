// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package objhttp

import (
	"context"
	"errors"
	"net"
	"net/http"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/reader/listing"
)

// TestListingClass: each label the command reports a failure by (Label)
// has one listing class, and so do the refusals the command tells apart by
// their marks. A new Class needs its row here.
func TestListingClass(t *testing.T) {
	cause := errors.New("cause")
	failure := func(c Class, status int, transient bool) error {
		return &Failure{Class: c, Status: status, Transient: transient, Cause: cause}
	}
	for _, c := range []struct {
		name string
		err  error
		want error
	}{
		{"auth", failure(ClassAuth, 403, false), listing.ErrAuth},
		{"credentials", &CredentialError{Source: "env", Err: cause}, listing.ErrAuth},
		{"access_denied", failure(ClassAccessDenied, 403, false), listing.ErrAuth},
		{"throttle", &ExhaustedError{Attempts: 9, Err: failure(ClassThrottle, 503, true)}, listing.ErrUnavailable},
		{"timeout", &ExhaustedError{Attempts: 9, Err: failure(ClassTimeout, 0, true)}, listing.ErrUnavailable},
		{"parse", &ExhaustedError{Attempts: 9, Err: failure(ClassParse, 200, true)}, listing.ErrUnavailable},
		{"unsupported", failure(ClassUnsupported, 0, false), listing.ErrUnsupported},
		{"not_found", failure(ClassNotFound, 404, false), listing.ErrNotFound},
		{"region_redirect", failure(ClassRegionRedirect, 301, false), listing.ErrInvalidRequest},
		{"unreachable", failure(ClassUnreachable, 0, false), listing.ErrUnavailable},
		{"server error", &ExhaustedError{Attempts: 9, Err: failure(ClassOther, 500, true)}, listing.ErrUnavailable},
		{"another answer", failure(ClassOther, 400, false), listing.ErrUnsupported},
		{"no answer", failure(ClassOther, 0, false), listing.ErrUnavailable},
		{"a refused source", source.Unsupported(cause), listing.ErrUnsupported},
		{"a protocol violation", source.Violation(cause), listing.ErrInvalidPage},
		{"an invalid page", ErrInvalidPage, listing.ErrInvalidPage},
	} {
		got := Classed(c.err)
		if !errors.Is(got, c.want) || !errors.Is(got, c.err) {
			t.Errorf("%s: %v, want %v around the failure", c.name, got, c.want)
		}
	}
}

func TestPlacementErrorDNSCause(t *testing.T) {
	original := &net.DNSError{
		IsNotFound:  true,
		IsTemporary: true,
		IsTimeout:   true,
		Name:        "secret.example",
		Server:      "10.0.0.1",
		Err:         "resolver diagnostic",
	}
	err := PlacementError(original, "provider")
	var dns *net.DNSError
	if !errors.As(err, &dns) {
		t.Error("placement error has no DNS cause")
	} else {
		if !dns.IsNotFound || !dns.IsTemporary || !dns.IsTimeout {
			t.Errorf("DNS flags were not preserved: %#v", dns)
		}
		if dns.Name != "" || dns.Server != "" || dns.Err != "" {
			t.Errorf("DNS cause contains diagnostics: %#v", dns)
		}
	}
	if !errors.Is(err, listing.ErrUnavailable) {
		t.Errorf("placement error lost its class: %v", err)
	}
	if got, want := err.Error(), listing.ErrUnavailable.Error(); got != want {
		t.Errorf("placement message = %q, want %q", got, want)
	}
	for _, diagnostic := range []string{original.Name, original.Server, original.Err} {
		if strings.Contains(err.Error(), diagnostic) {
			t.Errorf("placement message contains %q: %v", diagnostic, err)
		}
	}
}

func TestPlacementErrorOtherCauses(t *testing.T) {
	err := PlacementError(errors.New("transport diagnostic"), "provider")
	if cause := errors.Unwrap(err); cause != listing.ErrUnavailable {
		t.Errorf("non-DNS cause = %v, want the unavailable sentinel", cause)
	}

	err = PlacementError(&Failure{
		Status: http.StatusServiceUnavailable,
		Cause:  &net.DNSError{Name: "secret.example"},
	}, "provider")
	cause := errors.Unwrap(err)
	if errors.Unwrap(cause) != listing.ErrUnavailable ||
		cause.Error() != listing.ErrUnavailable.Error()+": provider 503" {
		t.Errorf("503 cause = %v, want the unavailable sentinel wrapped with provider 503", cause)
	}
	if f := Normalize(err); f.Status != http.StatusServiceUnavailable {
		t.Errorf("503 placement error normalizes to status %d, want its own", f.Status)
	}
}

// TestCallError: a failure is told in its class while ctx lasts, and is
// ctx's own error, of no class, once ctx has ended.
func TestCallError(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	failed := &Failure{Class: ClassAuth, Status: 403, Cause: errors.New("cause")}
	if err := CallError(ctx, failed); !errors.Is(err, listing.ErrAuth) || !errors.Is(err, failed) {
		t.Errorf("before the end: %v, want ErrAuth and the failure", err)
	}
	cancel()
	if err := CallError(ctx, failed); err != context.Canceled {
		t.Errorf("after it: %v, want context.Canceled", err)
	}
}
