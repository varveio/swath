// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package objhttp

import (
	"context"
	"crypto/tls"
	"errors"
	"io"
	"net"
	"net/http"
	"net/url"
	"strings"
	"testing"
	"testing/synctest"
	"time"

	"github.com/varveio/swath/internal/source"
)

// TestCertificateFinal: a refused certificate is final at once, never
// retried, so the unreachable fail-fast needs no grace for it.
func TestCertificateFinal(t *testing.T) {
	err := &url.Error{Op: "Get", URL: "https://h/", Err: &net.OpError{Op: "dial", Net: "tcp", Err: &tls.CertificateVerificationError{Err: errors.New("x509: unknown authority")}}}
	if f := Normalize(err); f.Transient {
		t.Fatal("a refused certificate is retried")
	}
}

// guardedGet is an attempt through a Guard: a GET whose body is read.
func guardedGet(c *http.Client, u string) func(ctx context.Context) (int, error) {
	return func(ctx context.Context) (int, error) {
		req, err := http.NewRequestWithContext(ctx, http.MethodGet, u, nil)
		if err != nil {
			return 0, err
		}
		resp, err := c.Do(req)
		if err != nil {
			return 0, err
		}
		defer resp.Body.Close()
		_, err = io.Copy(io.Discard, resp.Body)
		return resp.StatusCode, err
	}
}

// TestUnreachableRunWide: the fail-fast is the run's, not a client's. With
// nothing answered, a client whose connections fail (here a host not
// found) stops as unreachable once the grace has passed, and not before;
// once any client has had an answer, a client made later whose connections
// fail (a destination, a token endpoint first used hours in) is retried to
// exhaustion as before, never stopped as unreachable.
func TestUnreachableRunWide(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		hc := &http.Client{Transport: &Guard{Next: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			if r.URL.Host == "up.example" {
				return &http.Response{StatusCode: http.StatusOK, Body: io.NopCloser(strings.NewReader("ok")), Request: r}, nil
			}
			return nil, &net.OpError{Op: "dial", Net: "tcp", Err: &net.DNSError{Err: "no such host", Name: r.URL.Host, IsNotFound: true}}
		})}}
		const dead, up = "http://down.example/", "http://up.example/"
		r := Retry{MaxAttempts: 1000, BaseBackoff: time.Second, MaxBackoff: time.Second}

		grace, disarm := source.ArmUnreachable(0)
		var lone Counters
		start := time.Now()
		_, err := Do(t.Context(), r, &lone, guardedGet(hc, dead))
		if !errors.Is(err, source.ErrUnreachable) || Classify(err) != ClassUnreachable || lone.Load().UnreachableStops != 1 {
			t.Fatalf("nothing answered: %v (class %q)", err, Classify(err))
		}
		if d := time.Since(start); d < grace || d > grace+r.MaxBackoff {
			t.Fatalf("stopped after %s, want the first attempt past the grace of %s", d, grace)
		}
		disarm()

		_, disarm = source.ArmUnreachable(0)
		defer disarm()
		var first, later Counters
		if _, err := Do(t.Context(), r, &first, guardedGet(hc, up)); err != nil {
			t.Fatal(err)
		}
		r.MaxAttempts, start = 200, time.Now()
		_, err = Do(t.Context(), r, &later, guardedGet(hc, dead))
		var ex *ExhaustedError
		if !errors.As(err, &ex) || errors.Is(err, source.ErrUnreachable) || later.Load().UnreachableStops != 0 {
			t.Fatalf("a later client after an answer: %v", err)
		}
		if d := time.Since(start); d <= grace {
			t.Fatalf("the later client's attempts ended after %s, inside the grace of %s: they test nothing", d, grace)
		}
	})
}

// TestUnreachableSlowAnswer: an answer's headers turn the fail-fast off at
// once, while its body is still arriving: a slow first page is an answer,
// and connections refused meanwhile do not stop the run.
func TestUnreachableSlowAnswer(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, disarm := source.ArmUnreachable(0)
		defer disarm()
		source.ConnectFailed(time.Now()) // another worker's refused connection
		body, arrive := io.Pipe()
		hc := &http.Client{Transport: &Guard{Next: roundTripFunc(func(r *http.Request) (*http.Response, error) {
			return &http.Response{StatusCode: http.StatusOK, ContentLength: 2, Body: body, Request: r}, nil
		})}}
		done := make(chan error, 1)
		go func() {
			_, err := Do(t.Context(), Retry{MaxAttempts: 1}, &Counters{}, guardedGet(hc, "http://store.example/"))
			done <- err
		}()
		synctest.Wait() // the attempt reads a body that has not come
		if len(done) != 0 {
			t.Fatalf("the attempt ended before its body: %v", <-done)
		}
		if _, armed := source.UnreachableArmed(); armed {
			t.Fatal("still armed with the answer's headers in")
		}
		if expired, _ := source.ConnectFailed(time.Now().Add(time.Hour)); expired {
			t.Fatal("expired while an answer's body was arriving")
		}
		io.WriteString(arrive, "ok")
		arrive.Close()
		if err := <-done; err != nil {
			t.Fatal(err)
		}
	})
}
