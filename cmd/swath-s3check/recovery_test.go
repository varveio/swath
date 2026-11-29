// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"strings"
	"testing"
)

// writer is a checkRun writing under the run's prefix of e, as a check does.
func (e *env) writer(dir string) *checkRun {
	return &checkRun{ctx: context.Background(), bucket: e.stores["bucket"], vers: e.stores["versions"], prefix: e.r.root + dir + "/",
		res: &result{}, j: e.j, scrub: e.r.scrub}
}

// lostPut writes key to s with the answer lost: the journal holds the
// intent alone.
func (e *env) lostPut(t *testing.T, tt *checkRun, s *store, key string) {
	t.Helper()
	e.f.setDrop(func(r *http.Request, _ string) bool { return r.Method == http.MethodPut })
	defer e.f.setDrop(nil)
	if _, err := tt.put(s, key, []byte("lost"), nil); err == nil {
		t.Fatal("the dropped PUT answered")
	}
}

// assertHonest: whatever the cleanup could not delete, it names. It may
// report a key it did delete, never certify one it did not.
func (e *env) assertHonest(t *testing.T, left []string) {
	t.Helper()
	if held := e.left(); len(held) > 0 && len(left) == 0 {
		t.Errorf("the cleanup reported nothing left while the store holds %v", held)
	}
}

// bareDelete answers a plain DELETE of a versioned key as some stores do:
// the marker is made, but the answer names neither it nor its id.
func bareDelete(e *env, w http.ResponseWriter, r *http.Request, key string) bool {
	if r.Method != http.MethodDelete || r.URL.Query().Has("versionId") || r.URL.Query().Has("uploadId") {
		return false
	}
	name, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
	e.f.handle(httptest.NewRecorder(), r, name, key)
	w.WriteHeader(204)
	return true
}

// TestRecoveryListingDenied: credentials that may write but not list
// versions. A lost PUT to a versioned bucket made a version the journal
// has no id for; a plain delete only hides it behind a marker, and HEAD
// 404 does not show it gone. The cleanup must name the key.
func TestRecoveryListingDenied(t *testing.T) {
	for _, status := range []int{403, 400, 404} {
		t.Run(fmt.Sprint(status), func(t *testing.T) {
			e := newEnv(t, quirks{})
			tt := e.writer("lost")
			e.lostPut(t, tt, tt.vers, tt.key("k"))
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				if key == "" && r.URL.Query().Has("versions") {
					xmlError(w, status, map[int]string{403: "AccessDenied", 400: "InvalidArgument", 404: "NoSuchKey"}[status])
					return true
				}
				return bareDelete(e, w, r, key)
			})
			left := e.cleanup(t)
			e.assertHonest(t, left)
			if len(left) == 0 {
				t.Error("recovery without a versions listing reported the key clean")
			}
		})
	}
}

// TestRecoveryVersioningWithoutListing: a store that versions but answers
// 501 to a versions listing. The plain delete makes a marker; the cleanup
// may remove it, but cannot show the writes' versions gone, and must say so.
func TestRecoveryVersioningWithoutListing(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("lost")
	e.lostPut(t, tt, tt.vers, tt.key("k"))
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if key == "" && r.URL.Query().Has("versions") {
			xmlError(w, 501, "NotImplemented")
			return true
		}
		return bareDelete(e, w, r, key)
	})
	left := e.cleanup(t)
	e.assertHonest(t, left)
	if len(left) == 0 {
		t.Error("a versioning store without a versions listing: the cleanup reported the key clean")
	}
}

// TestRecoveryVersionDelete501: the store lists versions but answers 501
// to deleting one by id (R2 on an unversioned bucket sends ids it cannot
// delete by). The cleanup falls back to a plain delete.
func TestRecoveryVersionDelete501(t *testing.T) {
	e := newEnv(t, quirks{r2VersionIDs: true})
	tt := e.writer("lost")
	e.lostPut(t, tt, tt.bucket, tt.key("k"))
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if key == "" && r.URL.Query().Has("versions") { // lists the key while it is there
			entry := ""
			if len(e.f.buckets["bkt"].objs) > 0 {
				entry = fmt.Sprintf("<Version><Key>%s</Key><VersionId>r2x</VersionId></Version>", tt.key("k"))
			}
			fmt.Fprintf(w, "<ListVersionsResult><IsTruncated>false</IsTruncated>%s</ListVersionsResult>", entry)
			return true
		}
		return false
	})
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestRecoveryUnpaginatedVersions: a truncated versions page with no
// NextKeyMarker cannot be followed; the cleanup must not take it as the
// end of the key's versions.
func TestRecoveryUnpaginatedVersions(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("lost")
	k := tt.key("k")
	e.lostPut(t, tt, tt.vers, k)
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if key == "" && r.URL.Query().Has("versions") {
			fmt.Fprint(w, "<ListVersionsResult><IsTruncated>true</IsTruncated></ListVersionsResult>")
			return true
		}
		return false
	})
	left := e.cleanup(t)
	e.assertHonest(t, left)
	if len(left) == 0 {
		t.Error("a truncated versions page with no marker was taken as the end")
	}
}

// suspend adds a bucket whose versioning is suspended, as store "suspended".
func (e *env) suspend() *store {
	e.f.mu.Lock()
	e.f.buckets["sbkt"] = &fakeBucket{suspended: true, objs: map[string][]fakeVersion{}, spelling: map[string]string{}}
	e.f.mu.Unlock()
	s := e.mk("suspended", "sbkt")
	e.stores["suspended"] = s
	if err := e.j.add(entry{Store: s.name, Op: "store", Key: s.identity()}); err != nil {
		panic(err)
	}
	return s
}

// TestCleanupSuspendedVersioning: on a bucket whose versioning is
// suspended a PUT makes the version "null", and a plain delete replaces it
// with a delete marker whose id is "null". Nothing may be left, marker
// included, whether the PUT was answered or its answer lost.
func TestCleanupSuspendedVersioning(t *testing.T) {
	for _, lost := range []bool{false, true} {
		t.Run(fmt.Sprintf("lost=%v", lost), func(t *testing.T) {
			e := newEnv(t, quirks{})
			s := e.suspend()
			tt := e.writer("susp")
			k := tt.key("k")
			e.f.mu.Lock()
			e.f.put(e.f.buckets["sbkt"], k+"-other", []byte("x"), 0) // not the run's: must stay
			e.f.mu.Unlock()
			if lost {
				e.lostPut(t, tt, s, k)
			} else if _, err := tt.put(s, k, []byte("acked"), nil); err != nil {
				t.Fatal(err)
			}
			left := e.cleanup(t)
			held := e.left()
			if len(held) != 1 || !strings.Contains(held[0], "-other") {
				t.Errorf("the store holds %v, want only the key the run did not write", held)
			}
			if len(left) > 0 {
				t.Errorf("cleanup left %v", left)
			}
		})
	}
}

// TestInitiationUnresolved: an initiation answered 500, or 200 with no
// UploadId, may still have made an upload. The cleanup must find it.
func TestInitiationUnresolved(t *testing.T) {
	for _, answer := range []string{"500", "no id"} {
		t.Run(answer, func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				if r.Method != http.MethodPost || !r.URL.Query().Has("uploads") {
					return false
				}
				e.f.handle(httptest.NewRecorder(), r, "bkt", key) // the upload is made
				if answer == "500" {
					xmlError(w, 500, "InternalError")
				} else {
					fmt.Fprint(w, "<InitiateMultipartUploadResult></InitiateMultipartUploadResult>")
				}
				return true
			})
			if res := e.check(t, "overwrite-order"); res.Verdict != failed {
				t.Errorf("overwrite-order: %s %v %s", res.Verdict, res.Findings, res.Error)
			}
			e.f.setAnswer(nil)
			e.assertNothingLeft(t, e.cleanup(t))
		})
	}
}

// TestAbortUploadsPaginated: the uploads of a key may span pages.
func TestAbortUploadsPaginated(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("ups")
	k := tt.key("k")
	if err := e.j.add(entry{Store: "bucket", Op: "initiate", Key: k}); err != nil {
		t.Fatal(err)
	}
	e.f.mu.Lock()
	for range 3 {
		e.f.handle(httptest.NewRecorder(), httptest.NewRequest(http.MethodPost, "/bkt/"+k+"?uploads", nil), "bkt", k)
	}
	e.f.mu.Unlock()
	e.f.uploadPage = 1
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestTornJournal: a run killed mid-write leaves a last line cut short.
// That line's write was never sent, so the rest of the journal stands; a
// bad line before the end is corruption, and an error.
func TestTornJournal(t *testing.T) {
	dir := t.TempDir()
	good := `{"store":"bucket","op":"put","key":"a"}` + "\n" + `{"store":"bucket","op":"acked","key":"a"}` + "\n"
	torn := dir + "/torn"
	if err := os.WriteFile(torn, []byte(good+`{"store":"buck`), 0o600); err != nil {
		t.Fatal(err)
	}
	es, err := readJournal(torn)
	if err != nil || len(es) != 2 {
		t.Errorf("a torn last line: %d entries, %v; want the 2 before it", len(es), err)
	}
	bad := dir + "/bad"
	if err := os.WriteFile(bad, []byte(`{"store":"buck`+"\n"+good), 0o600); err != nil {
		t.Fatal(err)
	}
	if _, err := readJournal(bad); err == nil {
		t.Error("a bad line before the end read as no error")
	}
}
