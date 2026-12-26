// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package client

import (
	"context"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"sync"
	"sync/atomic"
	"testing"
	"testing/synctest"
	"time"

	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/objhttp/objhttptest"
)

// tokenServer is a local OAuth2 token endpoint: each refresh issues
// tok-N, valid for expires seconds (oauth2 treats a token as expired ten
// seconds early, so 1 forces a refresh on every use).
type tokenServer struct {
	*httptest.Server
	refreshes atomic.Int64
	expires   int
	delay     time.Duration // before answering
	status    int           // non-zero: answer with this status
}

func newTokenServer(t *testing.T, expires int) *tokenServer {
	ts := &tokenServer{expires: expires}
	ts.Server = httptest.NewServer(http.HandlerFunc(ts.answer))
	t.Cleanup(ts.Close)
	return ts
}

func (ts *tokenServer) answer(w http.ResponseWriter, r *http.Request) {
	n := ts.refreshes.Add(1)
	if err := r.ParseForm(); err != nil || r.Form.Get("grant_type") != "refresh_token" || r.Form.Get("refresh_token") != "rt" {
		http.Error(w, "bad grant", 400)
		return
	}
	select {
	case <-time.After(ts.delay):
	case <-r.Context().Done():
		return
	}
	if ts.status != 0 {
		w.Header().Set("Content-Type", "application/json")
		w.WriteHeader(ts.status)
		fmt.Fprint(w, `{"error":"invalid_grant","error_description":"Token has been expired or revoked."}`)
		return
	}
	w.Header().Set("Content-Type", "application/json")
	fmt.Fprintf(w, `{"access_token":"tok-%d","token_type":"Bearer","expires_in":%d}`, n, ts.expires)
}

// listServer answers objects.list with one object and records each
// request's Authorization header.
type listServer struct {
	*httptest.Server
	mu    sync.Mutex
	auths []string
}

func newListServer(t *testing.T) *listServer {
	ls := &listServer{}
	ls.Server = httptest.NewServer(http.HandlerFunc(ls.answer))
	t.Cleanup(ls.Close)
	return ls
}

func (ls *listServer) answer(w http.ResponseWriter, r *http.Request) {
	ls.mu.Lock()
	ls.auths = append(ls.auths, r.Header.Get("Authorization"))
	ls.mu.Unlock()
	if r.Header.Get("Authorization") == "" {
		http.Error(w, `{"error":{"code":401,"message":"no credentials","errors":[{"reason":"required"}]}}`, 401)
		return
	}
	fmt.Fprint(w, `{"kind":"storage#objects","items":[{"name":"a","size":"1"}]}`)
}

// slowTokens are a token endpoint, delay before each answer, and a listing
// endpoint, with the config of a client that reaches both in memory: the
// delay is synctest's.
func slowTokens(t *testing.T, delay time.Duration) (*tokenServer, *listServer, Config) {
	tok, ls := &tokenServer{expires: 3600, delay: delay}, &listServer{}
	hc := objhttptest.InMemory(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Host == "tokens.example" {
			tok.answer(w, r)
			return
		}
		ls.answer(w, r)
	})
	return tok, ls, Config{Endpoint: "http://store.example/storage/v1/", CredentialsFile: adc(t, authorizedUser("http://tokens.example/")), HTTPClient: hc}
}

func (ls *listServer) seen() []string {
	ls.mu.Lock()
	defer ls.mu.Unlock()
	return append([]string(nil), ls.auths...)
}

// adc points Application Default Credentials at an authorized-user file
// (gcloud auth application-default login writes this shape) whose token
// endpoint is tokenURL; an empty HOME keeps the developer's own gcloud
// file out of the test.
func adc(t *testing.T, body string) string {
	t.Helper()
	dir := t.TempDir()
	t.Setenv("HOME", dir)
	t.Setenv("APPDATA", dir)
	f := filepath.Join(dir, "adc.json")
	if err := os.WriteFile(f, []byte(body), 0o600); err != nil {
		t.Fatal(err)
	}
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", f)
	return f
}

func authorizedUser(tokenURL string) string {
	return fmt.Sprintf(`{"type":"authorized_user","client_id":"cid","client_secret":"cs","refresh_token":"rt","token_uri":%q}`, tokenURL)
}

// TestAuthorizedUserADC: ordinary gcloud credentials (authorized-user ADC)
// get a token at the first request and a fresh one when it expires,
// although the context New ran under has ended; the listing carries the
// token (the old client gave discovery a context it cancelled at once, so
// the first refresh failed before any request).
func TestAuthorizedUserADC(t *testing.T) {
	tok := newTokenServer(t, 1)
	adc(t, authorizedUser(tok.URL))
	ls := newListServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	c, err := New(ctx, Config{Endpoint: ls.URL + "/storage/v1/", Retry: objhttp.Retry{MaxAttempts: 1}})
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	if src, anon := c.Credentials(); anon || src != "application default credentials" {
		t.Fatalf("credentials %q anonymous=%v", src, anon)
	}
	for range 2 {
		p, err := c.List(context.Background(), &ListInput{Bucket: "b"})
		if err != nil {
			t.Fatal(err)
		}
		if len(p.Items) != 1 {
			t.Fatalf("items %v", p.Items)
		}
	}
	if got := ls.seen(); len(got) != 2 || got[0] != "Bearer tok-1" || got[1] != "Bearer tok-2" {
		t.Fatalf("Authorization headers %q, want the first token then the refreshed one", got)
	}
	if n := tok.refreshes.Load(); n != 2 {
		t.Fatalf("%d token refreshes, want 2", n)
	}
}

// TestCredentialsFileLifetime: an explicit authorized-user file behaves
// the same; a long-lived token is fetched once.
func TestCredentialsFileLifetime(t *testing.T) {
	tok := newTokenServer(t, 3600)
	f := adc(t, authorizedUser(tok.URL))
	t.Setenv("GOOGLE_APPLICATION_CREDENTIALS", "")
	ls := newListServer(t)
	ctx, cancel := context.WithCancel(context.Background())
	c, err := New(ctx, Config{Endpoint: ls.URL + "/storage/v1/", CredentialsFile: f, Retry: objhttp.Retry{MaxAttempts: 1}})
	cancel()
	if err != nil {
		t.Fatal(err)
	}
	for range 3 {
		if _, err := c.List(context.Background(), &ListInput{Bucket: "b"}); err != nil {
			t.Fatal(err)
		}
	}
	if got := ls.seen(); len(got) != 3 || got[2] != "Bearer tok-1" {
		t.Fatalf("Authorization headers %q", got)
	}
	if n := tok.refreshes.Load(); n != 1 {
		t.Fatalf("%d token refreshes, want 1 (the token is reused)", n)
	}
}

// TestSlowRefreshBounded: a token endpoint slower than the request timeout
// fails each attempt at the timeout, counted as a timeout and retried; the
// request ends bounded by the attempts and is a credential failure; no
// listing request goes out unauthenticated.
func TestSlowRefreshBounded(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		_, ls, cfg := slowTokens(t, 10*time.Second)
		cfg.CredentialsFile = "" // Application Default Credentials find the same file
		cfg.RequestTimeout, cfg.Retry = 150*time.Millisecond, objhttp.Retry{MaxAttempts: 2, BaseBackoff: time.Millisecond}
		c, err := New(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		start := time.Now()
		_, err = c.List(context.Background(), &ListInput{Bucket: "b"})
		if d := time.Since(start); d < 2*cfg.RequestTimeout || d > 2*cfg.RequestTimeout+cfg.BaseBackoff {
			t.Fatalf("List took %s, want two attempts of %s", d, cfg.RequestTimeout)
		}
		var ex *objhttp.ExhaustedError
		var ce *objhttp.CredentialError
		if !errors.As(err, &ex) || ex.Attempts != 2 || !errors.As(err, &ce) || !ce.Timeout {
			t.Fatalf("err %v, want two attempts exhausted on a credential timeout", err)
		}
		if objhttp.Classify(err) != objhttp.ClassTimeout || !objhttp.Requeue(err) {
			t.Fatalf("class %q: an exhausted token timeout is a requeued timeout, not a stop", objhttp.Classify(err))
		}
		if n := c.Counters(); n.Timeouts != 2 || n.Retries != 1 || n.Attempts != 0 || n.InflightMax != 0 {
			t.Fatalf("counters %+v, want two timeouts (one retried) and no HTTP attempt", n)
		}
		if len(ls.seen()) != 0 {
			t.Fatalf("listing requests %q without a token", ls.seen())
		}
	})
}

// TestRefusedGrant: a token endpoint that refuses the grant (revoked
// credentials) stops the request at once, not retried and not anonymous.
func TestRefusedGrant(t *testing.T) {
	tok := newTokenServer(t, 3600)
	tok.status = 400
	adc(t, authorizedUser(tok.URL))
	ls := newListServer(t)
	c, err := New(context.Background(), Config{Endpoint: ls.URL + "/storage/v1/", Retry: objhttp.Retry{BaseBackoff: time.Millisecond}})
	if err != nil {
		t.Fatal(err)
	}
	_, err = c.List(context.Background(), &ListInput{Bucket: "b"})
	var ce *objhttp.CredentialError
	var ex *objhttp.ExhaustedError
	if !errors.As(err, &ce) || ce.Transient || errors.As(err, &ex) {
		t.Fatalf("err %v, want a non-transient credential error", err)
	}
	if objhttp.Classify(err) != objhttp.ClassAuth {
		t.Fatalf("class %q, want auth", objhttp.Classify(err))
	}
	if n := tok.refreshes.Load(); n != 1 || len(ls.seen()) != 0 {
		t.Fatalf("%d refreshes, %d listing requests; want 1 and 0", n, len(ls.seen()))
	}
}

// TestTokenRedirectRefused: a redirect from the token endpoint is not
// followed, so the refresh token goes nowhere else.
func TestTokenRedirectRefused(t *testing.T) {
	var followed atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.URL.Path == "/token" {
			http.Redirect(w, r, "/elsewhere", http.StatusTemporaryRedirect) // which has the body sent again
			return
		}
		followed.Add(1)
		w.Header().Set("Content-Type", "application/json")
		_, _ = io.WriteString(w, `{"access_token":"tok","token_type":"Bearer","expires_in":3600}`)
	}))
	t.Cleanup(srv.Close)
	c, err := New(t.Context(), Config{CredentialsFile: adc(t, authorizedUser(srv.URL+"/token"))})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.ts.Wait(t.Context(), time.Minute); err == nil || followed.Load() != 0 {
		t.Fatalf("%v, the redirect followed %d times", err, followed.Load())
	}
}

// TestADCConfiguredButBroken: credentials that do not load or are not
// found refuse the client with a credential error instead of listing
// anonymously: an explicit file that is missing or malformed, and a
// library search that finds nothing. A malformed file the search finds is
// the provider's TestBrokenADCRefused.
func TestADCConfiguredButBroken(t *testing.T) {
	malformed := filepath.Join(t.TempDir(), "adc.json")
	if err := os.WriteFile(malformed, []byte(`{"type":"authorized_user",`), 0o600); err != nil {
		t.Fatal(err)
	}
	for name, f := range map[string]string{"missing file": filepath.Join(t.TempDir(), "absent.json"), "malformed file": malformed} {
		var ce *objhttp.CredentialError
		if _, err := New(context.Background(), Config{CredentialsFile: f}); !errors.As(err, &ce) {
			t.Fatalf("%s: err %v, want a credential error", name, err)
		}
	}
	// The search is injected, so the outcome does not depend on the host
	// running the test.
	_, err := newClient(context.Background(), Config{}, found(nil, errors.New("google: could not find default credentials")), objhttp.Pool(0, nil, nil, nil))
	var ce *objhttp.CredentialError
	if !errors.As(err, &ce) || ce.Transient {
		t.Fatalf("nothing found: err %v, want a credential error (auth)", err)
	}
}

// TestConcurrentBearerRequests checks the client's token-source wiring and
// bearer injection. Shared's waiter and refresh mechanics live in tokensource.
func TestConcurrentBearerRequests(t *testing.T) {
	synctest.Test(t, func(t *testing.T) {
		tok, listings, cfg := slowTokens(t, time.Second)
		c, err := New(context.Background(), cfg)
		if err != nil {
			t.Fatal(err)
		}
		var wg sync.WaitGroup
		for range 4 {
			wg.Go(func() {
				if _, err := c.List(context.Background(), &ListInput{Bucket: "b"}); err != nil {
					t.Error(err)
				}
			})
		}
		synctest.Wait() // no time passes: all four wait for the token
		if got := listings.seen(); len(got) != 0 || tok.refreshes.Load() != 1 {
			t.Fatalf("while a token is asked for: %d refreshes, listing requests %q, want one and none", tok.refreshes.Load(), got)
		}
		wg.Wait()
		if got := listings.seen(); len(got) != 4 || tok.refreshes.Load() != 1 {
			t.Fatalf("headers %q after %d refreshes", got, tok.refreshes.Load())
		} else {
			for _, auth := range got {
				if auth != "Bearer tok-1" {
					t.Errorf("Authorization %q", auth)
				}
			}
		}
	})
}

// TestAnonymousPrecedence: Anonymous sends no credentials, whatever the
// environment configures (here working ADC, whose token endpoint is never
// asked); it is the only way a request goes unauthenticated.
func TestAnonymousPrecedence(t *testing.T) {
	tok := newTokenServer(t, 3600)
	adc(t, authorizedUser(tok.URL))
	var auth atomic.Value
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		auth.Store(r.Header.Get("Authorization"))
		fmt.Fprint(w, `{"kind":"storage#objects"}`)
	}))
	defer srv.Close()
	c, err := New(context.Background(), Config{Endpoint: srv.URL + "/storage/v1/", Anonymous: true})
	if err != nil {
		t.Fatal(err)
	}
	if _, err := c.List(context.Background(), &ListInput{Bucket: "b"}); err != nil {
		t.Fatal(err)
	}
	if src, anon := c.Credentials(); !anon || src != "anonymous" || auth.Load().(string) != "" || tok.refreshes.Load() != 0 {
		t.Fatalf("credentials %q anonymous=%v, Authorization %q, %d token calls", src, anon, auth.Load(), tok.refreshes.Load())
	}
}
