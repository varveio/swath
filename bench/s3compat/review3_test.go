// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
	"testing"
)

// TestRecoveryMangledVersionKey: a store that lists a key holding a C0
// control with U+FFFD in its place (versitygw, 2026-11-29). Recovery of a
// lost PUT lists the key's versions and finds none named exactly; the
// version is still there, under the real key. The cleanup must not call it
// clean.
func TestRecoveryMangledVersionKey(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("lost")
	e.lostPut(t, tt, tt.vers, tt.key("x\x01"))
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if key != "" || !r.URL.Query().Has("versions") {
			return false
		}
		name, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		rec := httptest.NewRecorder()
		e.f.handle(rec, r, name, key)
		w.WriteHeader(rec.Code)
		w.Write(bytes.ReplaceAll(rec.Body.Bytes(), []byte("%01"), []byte("%EF%BF%BD")))
		return true
	})
	left := e.cleanup(t)
	e.assertHonest(t, left)
	if len(left) == 0 {
		t.Error("a versions listing that renames the key: the cleanup reported it clean")
	}
}

// TestCleanupDeleteError200: a DELETE answered 200 with an <Error> body has
// deleted nothing. The cleanup must name the key, not certify it.
func TestCleanupDeleteError200(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("err")
	if _, err := tt.plantKeys("k"); err != nil {
		t.Fatal(err)
	}
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodDelete {
			return false
		}
		w.WriteHeader(200)
		w.Write([]byte("<Error><Code>InternalError</Code></Error>"))
		return true
	})
	left := e.cleanup(t)
	e.assertHonest(t, left)
}

// TestCleanupFolderKey: a filesystem-backed store (versitygw) refuses to
// delete a key while keys under it as a folder remain: 400
// ErrDirectoryNotEmpty. The cleanup deletes the folder key last, or again
// once the keys under it are gone.
func TestCleanupFolderKey(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("dir")
	if _, err := tt.plantKeys("a", "a/b"); err != nil {
		t.Fatal(err)
	}
	parent, child := tt.key("a"), tt.key("a/b")
	refused := make(chan struct{})
	var once sync.Once
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodDelete {
			return false
		}
		if key == child { // the child goes only after the parent was refused
			e.f.mu.Unlock()
			<-refused
			e.f.mu.Lock()
			return false
		}
		if key == parent && len(e.f.buckets["bkt"].objs[e.f.id(child)]) > 0 {
			xmlError(w, 400, "ErrDirectoryNotEmpty")
			once.Do(func() { close(refused) })
			return true
		}
		return false
	})
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestJournalBoundAddressing: a journal written with path-style requests
// is not cleaned through virtual-host ones: the identity names the route.
func TestJournalBoundAddressing(t *testing.T) {
	e := newEnv(t, quirks{})
	if _, err := e.writer("addr").plantKeys("k"); err != nil {
		t.Fatal(err)
	}
	es, err := readJournal(e.jpath)
	if err != nil {
		t.Fatal(err)
	}
	moved := map[string]*store{}
	for name, s := range e.stores {
		c := *s
		c.virtualHost = true
		moved[name] = &c
	}
	if err := bound(moved, es); err == nil {
		t.Error("a path-style journal was accepted for virtual-host requests")
	}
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
