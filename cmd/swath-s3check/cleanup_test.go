// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"sync"
	"testing"
	"time"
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
// the earlier version's cleanup command can finish it.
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

// TestCleanupRefusedButStored: a PUT the store answers 400 while it
// stores the object is journaled refused, so the key's own cleanup sends
// nothing. The listing of the run's prefix at the end finds it, a key the
// journal records, and recovers it; so too on a store that lists no
// versions, through ListObjectsV2.
func TestCleanupRefusedButStored(t *testing.T) {
	for _, versions := range []string{"listed", "501", "an object listing"} {
		t.Run("versions "+versions, func(t *testing.T) {
			e := newEnv(t, quirks{})
			tt := e.writer("refused")
			k := tt.key("k")
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				switch {
				case r.Method == http.MethodPut && key == k:
					e.f.serve(r, key) // stored
					xmlError(w, 400, "InvalidRequest")
					return true
				case versions == "501" && key == "" && r.URL.Query().Has("versions"):
					xmlError(w, 501, "NotImplemented")
					return true
				case versions == "an object listing" && key == "" && r.URL.Query().Has("versions"):
					q := r.URL.Query()
					q.Del("versions")
					q.Set("list-type", "2")
					r.URL.RawQuery = q.Encode()
				}
				return false
			})
			if _, err := tt.put(tt.bucket, k, []byte("x"), nil); err != nil {
				t.Fatal(err)
			}
			e.assertNothingLeft(t, e.cleanup(t))
		})
	}
}

// TestCleanupVersionedWithoutHeaders: a versioned bucket whose answers
// carry no version headers (no X-Amz-Version-Id on the PUT, no
// delete-marker headers on DELETE or HEAD). The key's plain delete and
// HEAD 404 look clean while its version sits behind a marker; the listing
// of the run's prefix shows both, and the key is recovered by version.
func TestCleanupVersionedWithoutHeaders(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.mu.Lock()
	e.f.buckets["bkt"].versioned = true
	e.f.mu.Unlock()
	tt := e.writer("hdr")
	k := tt.key("k")
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if key != k || r.URL.Query().Has("versionId") {
			return false
		}
		rec := e.f.serve(r, key)
		w.WriteHeader(rec.Code) // no headers: neither version id nor marker
		w.Write(rec.Body.Bytes())
		return true
	})
	if _, err := tt.put(tt.bucket, k, []byte("x"), nil); err != nil {
		t.Fatal(err)
	}
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestCleanupForeignSpelling: a write whose answer was lost, to a store
// that stores the key under another spelling (SeaweedFS and versitygw fold
// //). Its recovery lists the key's versions, finds none named exactly and
// deletes nothing. The listing of the run's prefix names the object under
// its stored spelling, which the journal does not record: it is reported,
// and left in place.
func TestCleanupForeignSpelling(t *testing.T) {
	e := newEnv(t, quirks{foldSlashes: true})
	tt := e.writer("fold")
	e.lostPut(t, tt, tt.bucket, tt.key("a//b"))
	left := e.cleanup(t)
	stored := tt.key("a/b")
	if len(left) != 1 || !strings.Contains(left[0], strconv.Quote(stored)) || !strings.Contains(left[0], "not deleted") {
		t.Errorf("cleanup left %v, want %q named as not the run's", left, stored)
	}
	if held := e.left(); len(held) != 1 {
		t.Errorf("the store holds %v, want the folded key, not deleted", held)
	}
}

// TestCleanupNamesEachKeyOnce: a key whose own cleanup failed is named
// once, by that failure, not again by the listing of the run's prefix.
func TestCleanupNamesEachKeyOnce(t *testing.T) {
	e := newEnv(t, quirks{})
	if _, err := e.writer("denied").plantKeys("a", "b"); err != nil {
		t.Fatal(err)
	}
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodDelete {
			xmlError(w, 403, "AccessDenied")
			return true
		}
		return false
	})
	if left := e.cleanup(t); len(left) != 2 || !strings.Contains(left[0], "403 AccessDenied") || !strings.Contains(left[1], "403 AccessDenied") {
		t.Errorf("cleanup left %v, want each key once, with its DELETE's answer", left)
	}
}

// TestCleanupUnlistedPrefix: when the run's prefix cannot be listed to the
// end, the cleanup cannot show nothing is left: a versions listing
// refused, a truncated versions page without a marker, or, from a store
// that lists no versions, a truncated page without a token.
func TestCleanupUnlistedPrefix(t *testing.T) {
	for _, c := range []struct {
		name   string
		answer func(w http.ResponseWriter, q url.Values) bool
	}{
		{"versions refused", func(w http.ResponseWriter, q url.Values) bool {
			if q.Has("versions") {
				xmlError(w, 403, "AccessDenied")
				return true
			}
			return false
		}},
		{"versions truncated without a marker", func(w http.ResponseWriter, q url.Values) bool {
			if q.Has("versions") {
				fmt.Fprint(w, "<ListVersionsResult><IsTruncated>true</IsTruncated></ListVersionsResult>")
				return true
			}
			return false
		}},
		{"keys truncated without a token", func(w http.ResponseWriter, q url.Values) bool {
			switch {
			case q.Has("versions"):
				xmlError(w, 501, "NotImplemented")
			case q.Get("list-type") == "2" && q.Get("max-keys") == "":
				fmt.Fprint(w, "<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>")
			default:
				return false
			}
			return true
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, quirks{})
			if _, err := e.writer("unlisted").plantKeys("k"); err != nil {
				t.Fatal(err)
			}
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				q := r.URL.Query()
				return key == "" && q.Get("prefix") == e.r.root && c.answer(w, q)
			})
			left := e.cleanup(t)
			if len(left) != 1 || !strings.Contains(left[0], "to show nothing is left") {
				t.Errorf("cleanup left %v, want the unlisted prefix named", left)
			}
		})
	}
}

// TestCleanupRootOfEarlierJournal: a journal written before journals named
// the run's prefix still has it, as the prefix of its first write, the
// preflight object; one with neither cannot be swept, and says so.
func TestCleanupRootOfEarlierJournal(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("old")
	if _, err := tt.put(tt.bucket, e.r.root+preflightName, nil, nil); err != nil {
		t.Fatal(err)
	}
	if _, err := tt.plantKeys("k"); err != nil {
		t.Fatal(err)
	}
	es, err := readJournal(e.jpath)
	if err != nil {
		t.Fatal(err)
	}
	es = slices.DeleteFunc(es, func(x entry) bool { return x.Op == opRoot })
	if got := journalRoot(es); got != e.r.root {
		t.Errorf("the root of a journal without its line: %q, want %q", got, e.r.root)
	}
	noPreflight := slices.DeleteFunc(slices.Clone(es), func(x entry) bool { return strings.HasSuffix(x.Key, preflightName) })
	left := cleanup(context.Background(), e.stores, noPreflight, e.r.patience)
	if len(left) != 1 || !strings.Contains(left[0], "names no run prefix") {
		t.Errorf("cleanup left %v, want the missing prefix named", left)
	}
	e.assertNothingLeft(t, cleanup(context.Background(), e.stores, es, e.r.patience))
}

// TestPlainDeleteFolderHeadStillListed: after a plain delete, HEAD answers
// SeaweedFS's folder (200, application/x-directory, no body), while a
// listing still names the key, which the DELETE did not remove. The folder
// answer is let through only when no listing names the key: the key stays
// reported, by the key's own cleanup (the listing of the run's prefix at
// the end would name it too).
func TestPlainDeleteFolderHeadStillListed(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("dir")
	if _, err := tt.plantKeys("k/"); err != nil {
		t.Fatal(err)
	}
	k := tt.key("k/")
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		switch {
		case key != k:
			return false
		case r.Method == http.MethodDelete:
			w.WriteHeader(204) // and the object stays
		case r.Method == http.MethodHead:
			w.Header().Set("Content-Type", "application/x-directory")
			w.Header().Set("Content-Length", "0")
		default:
			return false
		}
		return true
	})
	c := cleaner{ctx: context.Background(), written: map[string]map[string]bool{}, patience: e.r.patience}
	if err := c.clean(e.stores[bucketStore], k, &plan{plain: true}); err == nil {
		t.Error("HEAD answered the folder while a listing names the key: the key's cleanup called it deleted")
	}
}

// TestSweepFolderLeftBehind: a store that lists the folder a deleted key
// ending in // leaves behind (SeaweedFS answers HEAD 200 for it) among the
// versions under the run's prefix. HEAD answers the folder and no listing
// of keys names it: it is not an object left, as for the key's own
// cleanup. Listed as a delete marker, it would be.
func TestSweepFolderLeftBehind(t *testing.T) {
	for _, marker := range []bool{false, true} {
		t.Run(fmt.Sprintf("marker=%v", marker), func(t *testing.T) {
			e := newEnv(t, quirks{foldSlashes: true, folderHead: true})
			tt := e.writer("dir")
			if _, err := tt.plantKeys("k//"); err != nil {
				t.Fatal(err)
			}
			folder, tag := tt.key("k/"), map[bool]string{false: "Version", true: "DeleteMarker"}[marker]
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				if q := r.URL.Query(); key != "" || !q.Has("versions") || q.Get("prefix") != e.r.root {
					return false
				}
				fmt.Fprintf(w, "<ListVersionsResult><IsTruncated>false</IsTruncated><%s><Key>%s</Key><VersionId>null</VersionId></%[1]s></ListVersionsResult>", tag, folder)
				return true
			})
			left := e.cleanup(t)
			if reported := len(left) == 1 && strings.Contains(left[0], strconv.Quote(folder)); reported != marker {
				t.Errorf("cleanup left %v; want the folder named: %v", left, marker)
			}
		})
	}
}

// TestCleanupConditionalRefusedButStored: conditional-put's first write,
// If-None-Match: * on a new key, answered 412 by a store that writes it
// anyway. The write is journaled refused, so the key's own cleanup sends
// nothing; the listing of the run's prefix finds the object, a key the
// journal records, and recovers it.
func TestCleanupConditionalRefusedButStored(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodPut || r.Header.Get("If-None-Match") != "*" {
			return false
		}
		r.Header.Del("If-None-Match")
		e.f.serve(r, key) // written unconditionally
		xmlError(w, 412, "PreconditionFailed")
		return true
	})
	e.check(t, "conditional-put")
	e.f.setAnswer(nil)
	if len(e.left()) == 0 {
		t.Fatal("the conditional PUT stored nothing")
	}
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestBackoff: the cleanup's backoff tries a request 5 times over 3.75 s
// of waits, the fixture's 10 times over 51.1 s; the cleanup's time budget
// is sized from the requests it may send and what each try is allowed.
func TestBackoff(t *testing.T) {
	if got := cleanupPatience.tries(); got != 5 {
		t.Errorf("the cleanup tries a request %d times, want 5", got)
	}
	if got := patience.tries(); got != 10 {
		t.Errorf("a fixture write is tried %d times, want 10", got)
	}
	if got, want := cleanupPatience.budget(1), 3750*time.Millisecond+5*2*time.Second; got != want {
		t.Errorf("one cleanup request's budget is %s, want %s", got, want)
	}
	if one, many := cleanupPatience.budget(keyRequests), cleanupPatience.budget(keyRequests*10); many != 10*one {
		t.Errorf("the budget of ten keys is %s, of one %s", many, one)
	}
	if got := patience.budget(100); got != 0 {
		t.Errorf("a backoff with no try has a budget: %s", got)
	}
}

// TestRetryKeepsLastAnswer: a context that ends while a request waits for
// its next try gets the store's last answer, not the context's error.
func TestRetryKeepsLastAnswer(t *testing.T) {
	ctx, cancel := context.WithCancel(context.Background())
	resp, err := cleanupPatience.retry(ctx, true, func() (*response, error) {
		cancel() // the wait that follows ends at once
		return &response{Status: 500, Body: []byte("<Error><Code>InternalError</Code></Error>")}, nil
	})
	if err != nil || resp == nil || resp.Status != 500 {
		t.Errorf("got %v, %v; want the 500 the store answered", resp, err)
	}
}

// scaledDown is b with its waits and tries a thousandth as long: the same
// number of tries, in milliseconds.
func scaledDown(b backoff) backoff { return backoff{b.first / 1000, b.limit / 1000, b.try / 1000} }

// TestCleanupGivesUpOnServerErrors: a store that answers 500 forever to
// the DELETE of some versions (a key holding a control character, on one
// hosted store) has each such key's DELETE sent as the cleanup's backoff
// allows, in each of the two passes, and no more; the cleanup then lists
// the run's prefix, and names each such key once with what the store
// answered.
func TestCleanupGivesUpOnServerErrors(t *testing.T) {
	e := newEnv(t, quirks{})
	e.r.patience, e.r.cleanupPatience = scaledDown(patience), scaledDown(cleanupPatience) // the run's two, in milliseconds
	w := e.writer("versions-order")
	refused := []string{w.key("x\x01"), w.key("x\x01a")}
	for _, k := range append(slices.Clone(refused), w.key("y")) {
		for range 2 {
			if _, err := w.put(e.stores[versionsStore], k, []byte("v"), nil); err != nil {
				t.Fatal(err)
			}
		}
	}
	deletes, listed := map[string]int{}, map[string]int{} // under the fake's lock, read once the cleanup has returned
	e.f.setAnswer(func(rw http.ResponseWriter, r *http.Request, key string) bool {
		bucket, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		q := r.URL.Query()
		switch {
		case r.Method == http.MethodDelete && q.Has("versionId") && slices.Contains(refused, key):
			deletes[key]++
			xmlError(rw, 500, "InternalError")
			return true
		case r.Method == http.MethodGet && q.Has("versions") && q.Get("prefix") == e.r.root:
			listed[bucket]++
		}
		return false
	})
	left, err := (&options{}).finish(io.Discard, e.r, e.jpath, e.stores)
	if err != nil {
		t.Fatal(err)
	}
	for _, k := range refused {
		if want := 2 * cleanupPatience.tries(); deletes[k] != want {
			t.Errorf("%q: %d DELETEs, want %d: the backoff's tries in each pass", k, deletes[k], want)
		}
		var named []string
		for _, l := range left {
			if strings.Contains(l, strconv.Quote(k)) {
				named = append(named, l)
			}
		}
		if len(named) != 1 || !strings.Contains(named[0], "500 InternalError") {
			t.Errorf("%q is named %q, want once with the store's 500 InternalError", k, named)
		}
	}
	if listed["vbkt"] == 0 {
		t.Errorf("the run's prefix was not listed at the end: %v", listed)
	}
	if strings.Contains(strings.Join(left, "\n"), "deadline") || len(left) != len(refused) {
		t.Errorf("left %q, want only the two refused keys", left)
	}
}

// TestCleanupListsAfterItsDeletesRunOut: DELETEs that get no answer use up
// the deletes' time budget; the last listing has its own, and still shows
// what the store holds. A key whose DELETE got no answer says so.
func TestCleanupListsAfterItsDeletesRunOut(t *testing.T) {
	e := newEnv(t, quirks{})
	w := e.writer("hang")
	k := w.key("k")
	if _, err := w.put(e.stores[bucketStore], k, []byte("v"), nil); err != nil {
		t.Fatal(err)
	}
	listed := 0
	e.f.setAnswer(func(rw http.ResponseWriter, r *http.Request, key string) bool {
		switch {
		case r.Method == http.MethodDelete:
			<-r.Context().Done() // no answer: the request ends with its context
			return true
		case r.Method == http.MethodGet && r.URL.Query().Get("prefix") == e.r.root:
			listed++
		}
		return false
	})
	es, err := readJournal(e.jpath)
	if err != nil {
		t.Fatal(err)
	}
	b := backoff{first: time.Microsecond, limit: 10 * time.Microsecond, try: 5 * time.Millisecond}
	left := cleanup(context.Background(), e.stores, es, b)
	joined := strings.Join(left, "\n")
	if listed == 0 || strings.Contains(joined, "to show nothing is left") || !strings.Contains(joined, strconv.Quote(k)+": ") || !strings.Contains(joined, "deadline exceeded") {
		t.Errorf("listed %d times; left %q; want the prefix listed and the key named with no answer", listed, left)
	}
}
