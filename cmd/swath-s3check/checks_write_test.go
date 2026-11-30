// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"net/http"
	"strings"
	"testing"
)

// TestConditionalPutOperational: a throttled or refused-credentials answer
// to a conditional PUT says nothing about conditional writes. It is an
// error, never a deviation.
func TestConditionalPutOperational(t *testing.T) {
	for _, c := range []struct {
		status int
		code   string
	}{{429, "TooManyRequests"}, {503, "SlowDown"}, {400, "SlowDown"}, {403, "AccessDenied"}, {400, "ExpiredToken"}} {
		t.Run(c.code, func(t *testing.T) {
			e := newEnv(t, quirks{})
			puts := 0
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				if r.Method != http.MethodPut || !strings.HasSuffix(key, "/c") {
					return false
				}
				if puts++; puts < 2 {
					return false
				}
				xmlError(w, c.status, c.code)
				return true
			})
			if res := e.check(t, "conditional-put"); res.Verdict == deviates {
				t.Errorf("%d %s judged a deviation: %v", c.status, c.code, res.Findings)
			}
		})
	}
}

// conditionalFault is a store that answers a conditional PUT with one
// status and does another thing: it writes and answers 412, answers 200
// and does not store, or answers 404 for a missing key and creates it.
func conditionalFault(e *env, kind string) func(w http.ResponseWriter, r *http.Request, key string) bool {
	return func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodPut {
			return false
		}
		inm, im := r.Header.Get("If-None-Match"), r.Header.Get("If-Match")
		name, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		b := e.f.buckets[name]
		exists := len(b.objs[e.f.id(key)]) > 0
		plain := r.Clone(r.Context())
		plain.Header.Del("If-None-Match")
		plain.Header.Del("If-Match")
		switch {
		case kind == "412-but-writes" && inm == "*" && exists:
			e.f.serve(plain, key)
			xmlError(w, 412, "PreconditionFailed")
			return true
		case kind == "200-not-stored" && im != "" && exists && !strings.HasPrefix(im, `"0000`):
			w.Header().Set("ETag", `"ffffffffffffffffffffffffffffffff"`)
			w.WriteHeader(200)
			return true
		case kind == "404-but-creates" && im != "" && !exists:
			e.f.serve(plain, key)
			xmlError(w, 404, "NoSuchKey")
			return true
		}
		return false
	}
}

// TestConditionalPutReadBack: conditional-put judges what the store did,
// read back, not only the status it answered. On a versioned bucket, a
// write made while answering 412 or 404 is a version the journal records
// as refused; the cleanup still finds it.
func TestConditionalPutReadBack(t *testing.T) {
	for _, kind := range []string{"412-but-writes", "200-not-stored", "404-but-creates"} {
		t.Run(kind, func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.mu.Lock()
			e.f.buckets["bkt"].versioned = true
			e.f.mu.Unlock()
			e.f.setAnswer(conditionalFault(e, kind))
			res := e.check(t, "conditional-put")
			if res.Verdict != deviates || res.Severity != silent {
				t.Errorf("got %s %s %v, want deviates silent", res.Verdict, res.Severity, res.Findings)
			}
			e.f.setAnswer(nil)
			e.assertNothingLeft(t, e.cleanup(t))
		})
	}
}

// TestConditionalPutReadbackFails: a refused write on the missing key whose
// read back fails cannot be known not to have stored the object: its
// intent must be journaled first, so the cleanup recovers the key.
func TestConditionalPutReadbackFails(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if !strings.HasSuffix(key, "/absent") {
			return false
		}
		switch r.Method {
		case http.MethodPut: // stored, and answered as refused
			plain := r.Clone(r.Context())
			plain.Header.Del("If-Match")
			e.f.serve(plain, key)
			xmlError(w, 404, "NoSuchKey")
		case http.MethodGet: // the read back gets no answer
			if c, _, err := w.(http.Hijacker).Hijack(); err == nil {
				c.Close()
			}
		default:
			return false
		}
		return true
	})
	e.check(t, "conditional-put")
	left := e.cleanup(t)
	e.assertHonest(t, left)
}

// TestConditionalPutReadbackUnavailable: a 412, as S3 answers, followed by
// a read back the store cannot serve (503) says nothing about the object.
// It is an error, not a write that changed the object.
func TestConditionalPutReadbackUnavailable(t *testing.T) {
	e := newEnv(t, quirks{})
	puts := 0
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if !strings.HasSuffix(key, "/c") {
			return false
		}
		if r.Method == http.MethodPut {
			puts++
			return false
		}
		if r.Method == http.MethodGet && puts == 2 { // after If-None-Match: *
			xmlError(w, 503, "ServiceUnavailable")
			return true
		}
		return false
	})
	res := e.check(t, "conditional-put")
	if res.Verdict == deviates {
		t.Errorf("an unavailable read back was judged a deviation: %v", res.Findings)
	}
}

// TestConditionalPutRefusedReadbackFails: on a versioned bucket, a
// conditional PUT to the existing key that the store writes while
// answering 412, followed by a read back the store cannot serve, may have
// made a version the journal records as refused. The check ends with an
// error, and the cleanup still finds the version.
func TestConditionalPutRefusedReadbackFails(t *testing.T) {
	for _, readback := range []string{"503", "no answer"} {
		t.Run(readback, func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.mu.Lock()
			e.f.buckets["bkt"].versioned = true
			e.f.mu.Unlock()
			write, wrote := conditionalFault(e, "412-but-writes"), false
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				switch {
				case r.Method == http.MethodPut && write(w, r, key):
					wrote = true
					return true
				case r.Method == http.MethodGet && wrote && strings.HasSuffix(key, "/c") && readback == "503":
					xmlError(w, 503, "ServiceUnavailable")
					return true
				case r.Method == http.MethodGet && wrote && strings.HasSuffix(key, "/c"):
					if c, _, err := w.(http.Hijacker).Hijack(); err == nil {
						c.Close()
					}
					return true
				}
				return false
			})
			if res := e.check(t, "conditional-put"); res.Verdict != failed {
				t.Errorf("got %s %v %q, want an error", res.Verdict, res.Findings, res.Error)
			}
			e.f.setAnswer(nil)
			e.assertNothingLeft(t, e.cleanup(t))
		})
	}
}

// TestConditionalPutRefusedOnNewKey: AWS answers If-None-Match: * on a key
// that does not exist (the check's prefix is fresh) with 200. A store that
// refuses it instead, whatever the status (B2's 501, a 400 NotImplemented
// or InvalidArgument, a 412), has no exclusive create: deviates stop,
// exit 1, never an error of the run.
func TestConditionalPutRefusedOnNewKey(t *testing.T) {
	for _, c := range []struct {
		status int
		code   string
		want   string
	}{
		{501, "NotImplemented", "conditional writes are not supported"},
		{400, "NotImplemented", "conditional writes are not supported"},
		{400, "InvalidArgument", "If-None-Match: * on a new key: 400 InvalidArgument, S3 answers 200"},
		{412, "PreconditionFailed", "If-None-Match: * on a new key: 412 PreconditionFailed, S3 answers 200"},
	} {
		t.Run(fmt.Sprintf("%d %s", c.status, c.code), func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				if r.Method == http.MethodPut && (r.Header.Get("If-None-Match") != "" || r.Header.Get("If-Match") != "") {
					xmlError(w, c.status, c.code)
					return true
				}
				return false
			})
			res := e.check(t, "conditional-put")
			if res.Verdict != deviates || res.Severity != stop || res.Error != "" || len(res.Findings) != 1 || !strings.Contains(res.Findings[0], c.want) {
				t.Errorf("got %s %s %q %q, want deviates stop: %s", res.Verdict, res.Severity, res.Findings, res.Error, c.want)
			}
			if code := exit([]*result{res}, nil, false); code != 1 {
				t.Errorf("exit %d, want 1", code)
			}
			e.f.setAnswer(nil)
			e.assertNothingLeft(t, e.cleanup(t))
		})
	}
}
