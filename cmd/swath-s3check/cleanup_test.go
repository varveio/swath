// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"net/http"
	"net/http/httptest"
	"strings"
	"sync"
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

// TestPlainDeleteVerified: an unversioned store that answers a plain DELETE
// 204 and keeps the object. The cleanup must find it still there.
func TestPlainDeleteVerified(t *testing.T) {
	e := newEnv(t, quirks{})
	if _, err := e.writer("keep").plantKeys("k"); err != nil {
		t.Fatal(err)
	}
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodDelete {
			return false
		}
		w.WriteHeader(204)
		return true
	})
	left := e.cleanup(t)
	e.assertHonest(t, left)
}

// TestPlainDeleteLeavesMarker: an endpoint that versions after all but
// names no version on the DELETE (and answers 204 to versionId=null,
// deleting nothing) leaves a delete marker; HEAD answers 404 with
// X-Amz-Delete-Marker: true. That key is not deleted: its versions remain.
func TestPlainDeleteLeavesMarker(t *testing.T) {
	e := newEnv(t, quirks{})
	key := e.r.root + "dm/k"
	e.f.mu.Lock()
	b := e.f.buckets["bkt"]
	b.versioned = true
	e.f.put(b, key, []byte("k"))
	e.f.mu.Unlock()
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, k string) bool {
		if r.Method != http.MethodDelete || k != key {
			return false
		}
		if r.URL.Query().Has("versionId") {
			if r.URL.Query().Get("versionId") == "null" {
				w.WriteHeader(204) // no such version: nothing deleted
				return true
			}
			return false
		}
		rec := httptest.NewRecorder()
		e.f.handle(rec, r, "bkt", k)
		w.Header().Set("X-Amz-Delete-Marker", "true") // and no X-Amz-Version-Id
		w.WriteHeader(rec.Code)
		return true
	})
	c := cleaner{ctx: context.Background(), written: map[string]map[string]bool{}}
	err := c.clean(e.stores[bucketStore], key, &plan{plain: true})
	if held := e.left(); len(held) > 0 && err == nil {
		t.Errorf("the key was called clean while the store holds %v", held)
	}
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

// TestCleanupOlderJournalOps: a journal of an earlier version records
// multipart uploads (initiate, upload, complete, done-upload), which this
// one does not clean up. The cleanup deletes nothing and names the op, so
// the earlier version's -cleanup can finish it.
func TestCleanupOlderJournalOps(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("old")
	if _, err := tt.plantKeys("k"); err != nil {
		t.Fatal(err)
	}
	if err := e.j.add(entry{Store: bucketStore, Op: "initiate", Key: tt.key("o")}); err != nil {
		t.Fatal(err)
	}
	left := e.cleanup(t)
	if len(left) != 1 || !strings.Contains(left[0], `initiate "`) || !strings.Contains(left[0], "nothing deleted") {
		t.Errorf("left %v, want the op named and nothing deleted", left)
	}
	if len(e.left()) == 0 {
		t.Error("the cleanup deleted from a journal it does not know")
	}
}

// TestPlainDeleteImplicitFolder: on SeaweedFS a key ending in // is
// stored as a folder's marker; once deleted, HEAD of the key still answers
// 200 (the implicit folder), while no listing names the key. The cleanup
// must call it gone, not left.
func TestPlainDeleteImplicitFolder(t *testing.T) {
	e := newEnv(t, quirks{foldSlashes: true, folderHead: true})
	if _, err := e.writer("dir").plantKeys("k//"); err != nil {
		t.Fatal(err)
	}
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestPlainDeleteHeadContradicts: after a plain delete, HEAD answers 200
// for what looks like an object (not SeaweedFS's folder), while no listing
// names the key. The two answers disagree, so the key stays reported.
func TestPlainDeleteHeadContradicts(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("dir")
	if _, err := tt.plantKeys("k/"); err != nil {
		t.Fatal(err)
	}
	k := tt.key("k/")
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodHead || key != k {
			return false
		}
		w.Header().Set("Content-Type", "binary/octet-stream")
		w.Header().Set("Content-Length", "0")
		return true
	})
	if left := e.cleanup(t); len(left) == 0 {
		t.Error("HEAD 200 for an object, against a listing without it: the cleanup called the key deleted")
	}
}
