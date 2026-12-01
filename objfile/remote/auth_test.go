// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package remote

import (
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"cloud.google.com/go/auth"
)

type tokenProviderFunc func(context.Context) (*auth.Token, error)

func (f tokenProviderFunc) Token(ctx context.Context) (*auth.Token, error) { return f(ctx) }

type recordingTransport struct {
	reqs   []*http.Request
	closed atomic.Int32
}

func (r *recordingTransport) RoundTrip(req *http.Request) (*http.Response, error) {
	r.reqs = append(r.reqs, req)
	if req.Body != nil {
		_ = req.Body.Close()
	}
	return &http.Response{StatusCode: http.StatusOK, Body: http.NoBody, Request: req}, nil
}

func (r *recordingTransport) CloseIdleConnections() { r.closed.Add(1) }

type trackingBody struct {
	io.Reader
	closed atomic.Bool
}

func (b *trackingBody) Close() error {
	b.closed.Store(true)
	return nil
}

func TestGCSAuthTransportCachesTokenAndSetsAuthHeader(t *testing.T) {
	var fetches atomic.Int32
	creds := auth.NewCredentials(&auth.CredentialsOptions{
		TokenProvider: tokenProviderFunc(func(context.Context) (*auth.Token, error) {
			fetches.Add(1)
			return &auth.Token{
				Value:  "tok-1",
				Expiry: time.Now().Add(time.Hour),
			}, nil
		}),
	})
	base := &recordingTransport{}
	tr, err := newGCSAuthTransport(context.Background(), base, creds)
	if err != nil {
		t.Fatal(err)
	}

	for i := range 3 {
		req, err := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://storage.googleapis.com/b/o", nil)
		if err != nil {
			t.Fatal(err)
		}
		resp, err := tr.RoundTrip(req)
		if err != nil {
			t.Fatalf("request %d: %v", i, err)
		}
		resp.Body.Close()
		if req.Header.Get("Authorization") != "" {
			t.Fatalf("request %d mutated caller's Authorization header", i)
		}
	}

	if got := fetches.Load(); got != 1 {
		t.Fatalf("token fetched %d times, want 1 (cached)", got)
	}
	if len(base.reqs) != 3 {
		t.Fatalf("forwarded %d requests, want 3", len(base.reqs))
	}
	for i, req := range base.reqs {
		if got := req.Header.Get("Authorization"); got != "Bearer tok-1" {
			t.Errorf("request %d Authorization = %q, want %q", i, got, "Bearer tok-1")
		}
		if got := req.Header.Get(quotaProjectHeader); got != "" {
			t.Errorf("request %d unexpected %s = %q", i, quotaProjectHeader, got)
		}
	}

	tr.CloseIdleConnections()
	if base.closed.Load() != 1 {
		t.Fatalf("CloseIdleConnections forwarded %d times, want 1", base.closed.Load())
	}
}

func TestGCSAuthTransportQuotaProjectHeader(t *testing.T) {
	creds := auth.NewCredentials(&auth.CredentialsOptions{
		TokenProvider: tokenProviderFunc(func(context.Context) (*auth.Token, error) {
			return &auth.Token{Value: "tok", Type: "Bearer", Expiry: time.Now().Add(time.Hour)}, nil
		}),
		QuotaProjectIDProvider: auth.CredentialsPropertyFunc(func(context.Context) (string, error) {
			return "cred-project", nil
		}),
	})
	base := &recordingTransport{}
	tr, err := newGCSAuthTransport(context.Background(), base, creds)
	if err != nil {
		t.Fatal(err)
	}

	// Without an existing header: credential-derived quota project is attached.
	req1, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://storage.googleapis.com/b/o", nil)
	if resp, err := tr.RoundTrip(req1); err != nil {
		t.Fatal(err)
	} else {
		resp.Body.Close()
	}
	if got := base.reqs[0].Header.Get(quotaProjectHeader); got != "cred-project" {
		t.Fatalf("default quota project = %q, want %q", got, "cred-project")
	}

	// With an existing header: caller's header is preserved.
	req2, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://storage.googleapis.com/b/o", nil)
	req2.Header.Set(quotaProjectHeader, "caller-project")
	if resp, err := tr.RoundTrip(req2); err != nil {
		t.Fatal(err)
	} else {
		resp.Body.Close()
	}
	if got := base.reqs[1].Header.Get(quotaProjectHeader); got != "caller-project" {
		t.Fatalf("caller quota project = %q, want %q", got, "caller-project")
	}

	// Error resolving quota project on construction is returned.
	wantErr := errors.New("quota lookup failed")
	badCreds := auth.NewCredentials(&auth.CredentialsOptions{
		TokenProvider: tokenProviderFunc(func(context.Context) (*auth.Token, error) {
			return &auth.Token{Value: "tok"}, nil
		}),
		QuotaProjectIDProvider: auth.CredentialsPropertyFunc(func(context.Context) (string, error) {
			return "", wantErr
		}),
	})
	if _, err := newGCSAuthTransport(context.Background(), base, badCreds); !errors.Is(err, wantErr) {
		t.Fatalf("newGCSAuthTransport error = %v, want %v", err, wantErr)
	}
}

func TestGCSAuthTransportUniverseDomain(t *testing.T) {
	t.Run("mismatch rejected and closes body", func(t *testing.T) {
		creds := auth.NewCredentials(&auth.CredentialsOptions{
			TokenProvider: tokenProviderFunc(func(context.Context) (*auth.Token, error) {
				return &auth.Token{Value: "tok", Expiry: time.Now().Add(time.Hour)}, nil
			}),
			UniverseDomainProvider: auth.CredentialsPropertyFunc(func(context.Context) (string, error) {
				return "custom.universe.example", nil
			}),
		})
		base := &recordingTransport{}
		tr, err := newGCSAuthTransport(context.Background(), base, creds)
		if err != nil {
			t.Fatal(err)
		}
		body := &trackingBody{Reader: strings.NewReader("payload")}
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://storage.googleapis.com/b/o", body)
		_, err = tr.RoundTrip(req)
		if err == nil || !strings.Contains(err.Error(), "custom.universe.example") {
			t.Fatalf("RoundTrip error = %v, want universe domain mismatch", err)
		}
		if !body.closed.Load() {
			t.Fatal("request body was not closed on universe domain mismatch")
		}
		if len(base.reqs) != 0 {
			t.Fatalf("base transport received %d requests, want 0", len(base.reqs))
		}
	})

	t.Run("compute-metadata skips universe domain check", func(t *testing.T) {
		var udCalled atomic.Bool
		creds := auth.NewCredentials(&auth.CredentialsOptions{
			TokenProvider: tokenProviderFunc(func(context.Context) (*auth.Token, error) {
				return &auth.Token{
					Value:    "mds-tok",
					Expiry:   time.Now().Add(time.Hour),
					Metadata: map[string]any{"auth.google.tokenSource": "compute-metadata"},
				}, nil
			}),
			UniverseDomainProvider: auth.CredentialsPropertyFunc(func(context.Context) (string, error) {
				udCalled.Store(true)
				return "custom.universe.example", nil
			}),
		})
		base := &recordingTransport{}
		tr, err := newGCSAuthTransport(context.Background(), base, creds)
		if err != nil {
			t.Fatal(err)
		}
		req, _ := http.NewRequestWithContext(context.Background(), http.MethodGet, "https://storage.googleapis.com/b/o", nil)
		resp, err := tr.RoundTrip(req)
		if err != nil {
			t.Fatalf("RoundTrip error = %v, want nil", err)
		}
		resp.Body.Close()
		if udCalled.Load() {
			t.Fatal("UniverseDomain was called for compute-metadata token")
		}
	})
}

func TestGCSAuthTransportClosesBodyOnTokenError(t *testing.T) {
	wantErr := errors.New("token fetch failed")
	creds := auth.NewCredentials(&auth.CredentialsOptions{
		TokenProvider: tokenProviderFunc(func(context.Context) (*auth.Token, error) {
			return nil, wantErr
		}),
	})
	base := &recordingTransport{}
	tr, err := newGCSAuthTransport(context.Background(), base, creds)
	if err != nil {
		t.Fatal(err)
	}
	body := &trackingBody{Reader: strings.NewReader("payload")}
	req, _ := http.NewRequestWithContext(context.Background(), http.MethodPost, "https://storage.googleapis.com/b/o", body)
	_, err = tr.RoundTrip(req)
	if !errors.Is(err, wantErr) {
		t.Fatalf("RoundTrip error = %v, want %v", err, wantErr)
	}
	if !body.closed.Load() {
		t.Fatal("request body was not closed when token fetch failed")
	}
	if len(base.reqs) != 0 {
		t.Fatalf("base transport received %d requests, want 0", len(base.reqs))
	}
}
