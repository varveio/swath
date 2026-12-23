// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/s3test"
)

const (
	b2TestID     = "005" + "0123456789abcdef012345"
	b2TestSecret = "K005the-secret"
)

// authorizeAt answers b2_authorize_account with each status and body in turn,
// the last again, and returns the keys the requests carried.
func authorizeAt(t *testing.T, answers ...string) *[]string {
	t.Helper()
	var got []string
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		id, secret, _ := r.BasicAuth()
		a := answers[min(len(got), len(answers)-1)]
		got = append(got, id+":"+secret)
		var status int
		body := ""
		fmt.Sscanf(a, "%d", &status)
		_, body, _ = strings.Cut(a, " ")
		if status == http.StatusFound {
			w.Header().Set("Location", body)
		}
		w.WriteHeader(status)
		fmt.Fprint(w, body)
	}))
	t.Cleanup(srv.Close)
	old := B2AuthorizeURL
	B2AuthorizeURL = srv.URL
	t.Cleanup(func() { B2AuthorizeURL = old })
	return &got
}

func b2Answer(url string) string { return `200 {"apiInfo":{"storageApi":{"s3ApiUrl":"` + url + `"}}}` }

// TestB2Endpoint: the answer's endpoint is taken only when it is one of
// Backblaze's; a passing failure is retried and a refused key is class auth.
func TestB2Endpoint(t *testing.T) {
	const want = "https://s3.us-east-005.backblazeb2.com"
	elsewhere := httptest.NewServer(http.HandlerFunc(func(http.ResponseWriter, *http.Request) { t.Error("a redirect was followed") }))
	defer elsewhere.Close()
	for _, c := range []struct {
		name     string
		answers  []string
		endpoint string
		auth     bool
		requests int
	}{
		{"named", []string{b2Answer(want)}, want, false, 1},
		{"retried", []string{"503 {}", "200 not JSON", b2Answer(want + "/")}, want, false, 3},
		{"refused", []string{`401 {"code":"unauthorized"}`}, "", true, 1},
		{"another host", []string{b2Answer("https://s3.us-east-005.example.com")}, "", false, 1},
		{"a host that ends like one", []string{b2Answer("https://evil.example/s3.us-east-005.backblazeb2.com")}, "", false, 1},
		{"not https", []string{b2Answer("http://s3.us-east-005.backblazeb2.com")}, "", false, 1},
		{"none", []string{"200 {}"}, "", false, 1},
		{"redirect", []string{"302 " + elsewhere.URL}, "", false, 1},
	} {
		t.Run(c.name, func(t *testing.T) {
			s3test.NoCredentials(t)
			t.Setenv("AWS_ACCESS_KEY_ID", b2TestID)
			t.Setenv("AWS_SECRET_ACCESS_KEY", b2TestSecret)
			sent := authorizeAt(t, c.answers...)
			got, err := B2Endpoint(context.Background(), Config{})
			var ce *objhttp.CredentialError
			if got != c.endpoint || (err == nil) != (c.endpoint != "") || errors.As(err, &ce) != c.auth {
				t.Errorf("%q, %v", got, err)
			}
			if len(*sent) != c.requests || (*sent)[0] != b2TestID+":"+b2TestSecret {
				t.Errorf("%d requests, want %d; the first with the key: %v", len(*sent), c.requests, (*sent)[0] == b2TestID+":"+b2TestSecret)
			}
			if err != nil && strings.Contains(err.Error(), "secret") {
				t.Errorf("the message quotes the secret: %v", err)
			}
		})
	}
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
			sent := authorizeAt(t, b2Answer("https://s3.us-east-005.backblazeb2.com"))
			_, err := B2Endpoint(context.Background(), c.cfg)
			var ce *objhttp.CredentialError
			if len(*sent) != 0 || errors.Is(err, source.ErrUnsupported) != c.unsupported || errors.As(err, &ce) == c.unsupported {
				t.Errorf("%d requests, %v", len(*sent), err)
			}
			if err != nil && (strings.Contains(err.Error(), c.id) || strings.Contains(err.Error(), "the-secret")) {
				t.Errorf("the refusal quotes a key: %v", err)
			}
		})
	}
}
