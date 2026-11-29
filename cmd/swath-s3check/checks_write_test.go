// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestConditionalPutRefusedButWritten: on a versioned bucket, a store that
// writes If-None-Match: * over an existing key but answers 412 has made a
// version the journal records as refused. The cleanup must still find it.
func TestConditionalPutRefusedButWritten(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.mu.Lock()
	e.f.buckets["bkt"].versioned = true
	e.f.mu.Unlock()
	puts := 0
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodPut || !strings.HasSuffix(key, "/c") {
			return false
		}
		if puts++; puts != 2 { // the second PUT is If-None-Match: * on the existing key
			return false
		}
		plain := r.Clone(r.Context())
		plain.Header.Del("If-None-Match")
		e.f.handle(httptest.NewRecorder(), plain, "bkt", key)
		xmlError(w, 412, "PreconditionFailed")
		return true
	})
	if res := e.check(t, "conditional-put"); res.Verdict != deviates {
		t.Errorf("a refused write that wrote: %s %v", res.Verdict, res.Findings)
	}
	e.assertNothingLeft(t, e.cleanup(t))
}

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
// read back, not only the status it answered; a key it created while
// answering 404 is cleaned up.
func TestConditionalPutReadBack(t *testing.T) {
	for _, kind := range []string{"412-but-writes", "200-not-stored", "404-but-creates"} {
		t.Run(kind, func(t *testing.T) {
			e := newEnv(t, quirks{})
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

// TestOverwriteEndsUpload: Garage drops an open multipart upload when a
// plain PUT replaces its key, so the next part answers 404 NoSuchUpload.
// That is unlike AWS, which keeps the upload: differs, not an error.
func TestOverwriteEndsUpload(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut && r.URL.Query().Has("uploadId") {
			delete(e.f.uploads, r.URL.Query().Get("uploadId"))
			xmlError(w, 404, "NoSuchUpload")
			return true
		}
		return false
	})
	res := e.check(t, "overwrite-order")
	if res.Verdict != differs || !strings.Contains(strings.Join(res.Findings, " "), "NoSuchUpload") {
		t.Errorf("got %s %v %q, want differs naming NoSuchUpload", res.Verdict, res.Findings, res.Error)
	}
	e.f.setAnswer(nil)
	e.assertNothingLeft(t, e.cleanup(t))
}
