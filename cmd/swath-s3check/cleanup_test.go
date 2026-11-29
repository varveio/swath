// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"net/http"
	"net/http/httptest"
	"testing"
)

// TestVersionDeleteVerified: a store that answers DELETE ?versionId= 204
// and keeps the version. The cleanup must not certify the key clean.
func TestVersionDeleteVerified(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("keep")
	if _, err := tt.put(tt.vers, tt.key("k"), []byte("k"), nil); err != nil {
		t.Fatal(err)
	}
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodDelete || !r.URL.Query().Has("versionId") {
			return false
		}
		w.WriteHeader(204)
		return true
	})
	left := e.cleanup(t)
	e.assertHonest(t, left)
}

// TestAbortVerified: a store that answers an abort 204 and keeps the
// upload. The cleanup lists the key's uploads again and must find it.
func TestAbortVerified(t *testing.T) {
	e := newEnv(t, quirks{})
	k := e.writer("ups").key("k")
	if err := e.j.add(entry{Store: "bucket", Op: "initiate", Key: k}); err != nil {
		t.Fatal(err)
	}
	e.f.mu.Lock()
	e.f.handle(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/bkt/"+k+"?uploads", nil), "bkt", k)
	e.f.mu.Unlock()
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodDelete || !r.URL.Query().Has("uploadId") {
			return false
		}
		w.WriteHeader(204)
		return true
	})
	e.assertHonest(t, e.cleanup(t))
}
