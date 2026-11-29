// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"strings"
	"testing"
)

// TestPreflightVersionsBucket: the versions bucket is checked (versioning
// on, nothing under the run's prefix) before anything is written to it.
func TestPreflightVersionsBucket(t *testing.T) {
	t.Run("versioning off", func(t *testing.T) {
		e := newEnv(t, quirks{})
		e.f.buckets["vbkt"].versioned = false
		n := e.putsTo("vbkt")
		if err := e.r.preflight(context.Background()); err == nil {
			t.Error("the preflight passed a versions bucket with versioning off")
		}
		if n.Load() > 0 {
			t.Errorf("%d PUTs reached the versions bucket before its versioning was checked", n.Load())
		}
	})
	t.Run("prefix holds versions", func(t *testing.T) {
		e := newEnv(t, quirks{})
		e.f.mu.Lock()
		b := e.f.buckets["vbkt"]
		e.f.put(b, e.r.root+"preflight", []byte("old"), 0)
		e.f.mu.Unlock()
		n := e.putsTo("vbkt")
		if err := e.r.preflight(context.Background()); err == nil {
			t.Error("the preflight passed a versions bucket whose run prefix holds versions")
		}
		if n.Load() > 0 {
			t.Errorf("%d PUTs reached a versions bucket whose run prefix holds versions", n.Load())
		}
	})
}

// TestPreflightHiddenEntries: the ordinary bucket's run prefix holds no
// live object but a version behind a delete marker, or an open upload. A
// lost write's recovery deletes every version of its key and aborts its
// key's uploads, so the preflight must refuse a prefix that holds any.
func TestPreflightHiddenEntries(t *testing.T) {
	t.Run("version behind a marker", func(t *testing.T) {
		e := newEnv(t, quirks{})
		e.f.mu.Lock()
		b := e.f.buckets["bkt"]
		b.versioned = true
		e.f.put(b, e.r.root+"old", []byte("old"), 0)
		e.f.mu.Unlock()
		req := httptest.NewRequest(http.MethodDelete, "/bkt/"+e.r.root+"old", nil)
		e.f.mu.Lock()
		e.f.handle(httptest.NewRecorder(), req, "bkt", e.r.root+"old")
		e.f.mu.Unlock()
		if err := e.r.preflight(context.Background()); err == nil {
			t.Error("the preflight passed a run prefix holding a hidden version")
		}
	})
	t.Run("open upload", func(t *testing.T) {
		e := newEnv(t, quirks{})
		e.f.mu.Lock()
		e.f.uploads["99"] = &fakeUpload{bucket: "bkt", key: e.r.root + "up", parts: map[int][]byte{}}
		e.f.mu.Unlock()
		if err := e.r.preflight(context.Background()); err == nil {
			t.Error("the preflight passed a run prefix holding an open upload")
		}
	})
}

// TestPreflightVersionsFailure: the ordinary bucket's versions listing
// answers 500. The prefix may hold a version behind a marker, and a lost
// write's recovery would delete it, so the preflight must not read a
// failure as an empty prefix. A store that does not list versions at all
// (501) still passes: its recovery never deletes by version.
func TestPreflightVersionsFailure(t *testing.T) {
	for _, c := range []struct {
		status int
		pass   bool
	}{{500, false}, {403, false}, {501, true}} {
		t.Run(fmt.Sprint(c.status), func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				if r.Method != http.MethodGet || !r.URL.Query().Has("versions") || !strings.HasPrefix(r.URL.Path, "/bkt") {
					return false
				}
				xmlError(w, c.status, "InternalError")
				return true
			})
			err := e.r.unused(context.Background(), e.stores["bucket"], false)
			if c.pass && err != nil {
				t.Errorf("a store that does not list versions failed the preflight: %v", err)
			}
			if !c.pass && err == nil {
				t.Errorf("a %d versions listing passed the preflight as an empty prefix", c.status)
			}
		})
	}
}

// TestDeviationKeptAfterError: a check that finds a deviation and then
// cannot finish keeps the deviation, with the error beside it, and the run
// exits 2 (LocalStack 4.14's token-resume: keys missing, then a 500).
func TestDeviationKeptAfterError(t *testing.T) {
	e := newEnv(t, quirks{})
	lossy := check{id: "lossy", run: func(t *checkRun) error {
		t.deviate(silent, "2 missing")
		return errors.New("500 InternalError")
	}}
	res := e.r.run(context.Background(), []check{lossy})
	if res[0].Verdict != deviates || res[0].Severity != silent || res[0].Error == "" {
		t.Errorf("got %s %s %q, want deviates silent with the error", res[0].Verdict, res[0].Severity, res[0].Error)
	}
	if got := exit(res, nil, false); got != 2 {
		t.Errorf("exit %d, want 2: the check did not finish", got)
	}
}
