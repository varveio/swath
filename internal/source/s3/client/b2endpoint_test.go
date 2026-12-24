// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"cmp"
	"context"
	"errors"
	"io"
	"net/http"
	"strings"
	"testing"
	"testing/iotest"
	"time"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

const (
	b2TestID     = "005" + "0123456789abcdef012345"
	b2TestSecret = "K005the-secret"
)

type b2Reply struct {
	status int
	body   string
	cut    error // ends the body, if not io.EOF
}

func b2Names(endpoint string) b2Reply {
	return b2Reply{status: http.StatusOK, body: `{"apiInfo":{"storageApi":{"s3ApiUrl":"` + endpoint + `"}}}`}
}

// authorize answers each request with the next of replies, and records the
// URL and the key each carried.
type authorize struct {
	replies []b2Reply
	sent    []string
}

func (a *authorize) RoundTrip(r *http.Request) (*http.Response, error) {
	id, secret, _ := r.BasicAuth()
	a.sent = append(a.sent, r.URL.String()+" "+id+":"+secret)
	if len(a.sent) > len(a.replies) {
		return nil, errors.New("one request too many")
	}
	reply := a.replies[len(a.sent)-1]
	h := http.Header{}
	if reply.status == http.StatusFound {
		h.Set("Location", "https://elsewhere.example/")
	}
	return &http.Response{StatusCode: reply.status, Header: h, Body: io.NopCloser(io.MultiReader(strings.NewReader(reply.body), iotest.ErrReader(cmp.Or(reply.cut, io.EOF)))), Request: r}, nil
}

// TestB2Endpoint: the answer's endpoint is taken only when it is one of
// Backblaze's; a passing failure is retried and a refused key is class auth.
func TestB2Endpoint(t *testing.T) {
	const want = "https://s3.us-east-005.backblazeb2.com"
	for _, c := range []struct {
		name     string
		replies  []b2Reply
		endpoint string
		auth     bool // refused as class auth
	}{
		{"named", []b2Reply{b2Names(want)}, want, false},
		{"retried", []b2Reply{{status: 503, body: "{}"}, {status: 200, body: "not JSON"}, {status: 200, body: "{", cut: io.ErrUnexpectedEOF}, b2Names(want + "/")}, want, false},
		{"refused", []b2Reply{{status: 401, body: `{"code":"unauthorized"}`}}, "", true},
		{"refused, cut short", []b2Reply{{status: 401, body: "{", cut: io.ErrUnexpectedEOF}}, "", true},
		{"another host", []b2Reply{b2Names("https://s3.us-east-005.example.com")}, "", false},
		{"a path that ends like one", []b2Reply{b2Names("https://evil.example/s3.us-east-005.backblazeb2.com")}, "", false},
		{"not https", []b2Reply{b2Names("http://s3.us-east-005.backblazeb2.com")}, "", false},
		{"none", []b2Reply{{status: 200, body: "{}"}}, "", false},
		{"redirect", []b2Reply{{status: 302}}, "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			s3test.NoCredentials(t)
			t.Setenv("AWS_ACCESS_KEY_ID", b2TestID)
			t.Setenv("AWS_SECRET_ACCESS_KEY", b2TestSecret)
			rt := &authorize{replies: c.replies}
			got, err := B2Endpoint(t.Context(), withHTTP(Config{}, rt))
			var ce *objhttp.CredentialError
			if got != c.endpoint || (err == nil) != (c.endpoint != "") || errors.As(err, &ce) != c.auth {
				t.Errorf("%q, %v", got, err)
			}
			if err != nil && strings.Contains(err.Error(), b2TestSecret) {
				t.Errorf("the message quotes the secret: %v", err)
			}
			if len(rt.sent) != len(c.replies) {
				t.Fatalf("%d requests, want %d", len(rt.sent), len(c.replies))
			}
			for _, s := range rt.sent {
				if s != B2AuthorizeURL+" "+b2TestID+":"+b2TestSecret {
					t.Errorf("sent %q", s)
				}
			}
		})
	}
}

// TestB2EndpointRetry: the lookup's attempts are admitted and repeated as
// cfg.Retry says: no more are sent than its attempts, and each takes a token
// of its rate cap.
func TestB2EndpointRetry(t *testing.T) {
	s3test.NoCredentials(t)
	t.Setenv("AWS_ACCESS_KEY_ID", b2TestID)
	t.Setenv("AWS_SECRET_ACCESS_KEY", b2TestSecret)
	t.Run("attempts", func(t *testing.T) {
		rt := &authorize{replies: []b2Reply{{status: 503, body: "{}"}, {status: 503, body: "{}"}}}
		cfg := Config{Retry: objhttp.Retry{MaxAttempts: 2, BaseBackoff: time.Nanosecond, MaxBackoff: time.Nanosecond}}
		_, err := B2Endpoint(t.Context(), withHTTP(cfg, rt))
		var ex *objhttp.ExhaustedError
		if !errors.As(err, &ex) || ex.Attempts != 2 || len(rt.sent) != 2 {
			t.Fatalf("%d requests, %v; want 2, exhausted", len(rt.sent), err)
		}
	})
	t.Run("rate", func(t *testing.T) {
		rate := objhttp.NewRate(objhttp.MinRate) // one token now, the next in 1,000 s
		rt := &authorize{replies: []b2Reply{{status: 503, body: "{}"}}}
		cfg := Config{Retry: objhttp.Retry{MaxAttempts: 1, Rate: rate}}
		if _, err := B2Endpoint(t.Context(), withHTTP(cfg, rt)); err == nil || len(rt.sent) != 1 {
			t.Fatalf("%d requests, %v; want 1, refused", len(rt.sent), err)
		}
		ctx, cancel := context.WithCancel(t.Context())
		cancel()
		if err := rate.Wait(ctx); err == nil {
			t.Error("the attempt took no token: the cap's first is still there")
		}
	})
}

// TestB2EndpointSendsNoOtherKey: only a key of the form of Backblaze's is sent,
// and only where the server is verified; the request holds its secret.
func TestB2EndpointSendsNoOtherKey(t *testing.T) {
	for _, c := range []struct {
		name, id, token string
		cfg             Config
		unsupported     bool
	}{
		{"Amazon's", "AKIAIOSFODNN7EXAMPLE", "", Config{}, false},
		{"R2's", "0123456789abcdef0123456789abcdef", "", Config{}, false},
		{"the master key", "0123456789ab", "", Config{}, false},
		{"a temporary one", b2TestID, "token", Config{}, false},
		{"anonymous", b2TestID, "", Config{Anonymous: true}, true},
		{"unverified", b2TestID, "", Config{Trust: source.Trust{NoVerify: true}}, true},
	} {
		t.Run(c.name, func(t *testing.T) {
			s3test.NoCredentials(t)
			t.Setenv("AWS_ACCESS_KEY_ID", c.id)
			t.Setenv("AWS_SECRET_ACCESS_KEY", b2TestSecret)
			t.Setenv("AWS_SESSION_TOKEN", c.token)
			rt := &authorize{}
			_, err := B2Endpoint(t.Context(), withHTTP(c.cfg, rt))
			var ce *objhttp.CredentialError
			if len(rt.sent) != 0 || errors.Is(err, source.ErrUnsupported) != c.unsupported || errors.As(err, &ce) == c.unsupported {
				t.Errorf("%d requests, %v", len(rt.sent), err)
			}
			if err != nil && (strings.Contains(err.Error(), c.id) || strings.Contains(err.Error(), "the-secret")) {
				t.Errorf("the refusal quotes a key: %v", err)
			}
		})
	}
}
