// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"net/http"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"
)

// bareDelete answers a plain DELETE of a versioned key as some stores do:
// the marker is made, but the answer names neither it nor its id.
func bareDelete(e *env, w http.ResponseWriter, r *http.Request, key string) bool {
	if r.Method != http.MethodDelete || r.URL.Query().Has("versionId") {
		return false
	}
	e.f.serve(r, key)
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
	if err := e.j.add(entry{Store: s.name, Op: opStore, Key: s.identity()}); err != nil {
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
			e.f.put(e.f.buckets["sbkt"], k+"-other", []byte("x")) // not the run's: must stay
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
			// The key the run did not write is listed under its prefix, so
			// the cleanup names it, and does not delete it.
			if len(left) != 1 || !strings.Contains(left[0], `k-other"`) || !strings.Contains(left[0], "not deleted") {
				t.Errorf("cleanup left %v, want the key it did not write named alone", left)
			}
		})
	}
}

// TestRecoveryMangledVersionKey: a store that lists a key holding a C0
// control with U+FFFD in its place (versitygw, 2026-11-29). Recovery of a
// lost PUT lists the key's versions and finds none named exactly; the
// version is still there, under the real key. The cleanup must not call it
// clean.
func TestRecoveryMangledVersionKey(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("lost")
	e.lostPut(t, tt, tt.vers, tt.key("x\x01"))
	e.f.setAnswer(renameVersionKeys(e))
	left := e.cleanup(t)
	e.assertHonest(t, left)
	if len(left) == 0 {
		t.Error("a versions listing that renames the key: the cleanup reported it clean")
	}
}

// TestRecoveryOpaqueMarkers: a store whose versions pages end on an opaque
// NextKeyMarker (SeaweedFS, MinIO), one that sorts after the key while the
// key still has versions on the next page. Recovery follows the markers
// until a page no longer holds the key, and finds every version.
func TestRecoveryOpaqueMarkers(t *testing.T) {
	e := newEnv(t, quirks{opaqueMarkers: true, shortPages: 1})
	tt := e.writer("lost")
	k := tt.key("k")
	if _, err := tt.put(tt.vers, k+"x", []byte("after"), nil); err != nil {
		t.Fatal(err)
	}
	for range 3 { // more than the cleanup's two passes take one page each
		e.lostPut(t, tt, tt.vers, k)
	}
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestRecoveryMisorderedVersions: a versions listing of the key that sends
// an entry of a longer key (kx) between two of the key's own, one entry a
// page. Recovery follows the markers to the final page and finds every
// version of the key; one that ended at the first page holding none of
// the key's would leave the rest.
func TestRecoveryMisorderedVersions(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("lost")
	k := tt.key("k")
	for range 3 { // more than the cleanup's two passes take one page each
		e.lostPut(t, tt, tt.vers, k)
	}
	// kx is not the run's: the cleanup leaves it, so it stays in every listing.
	e.f.mu.Lock()
	e.f.put(e.f.buckets["vbkt"], k+"x", []byte("not the run's"))
	e.f.mu.Unlock()
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		q := r.URL.Query()
		if key != "" || !q.Has("versions") || q.Get("prefix") != k {
			return false
		}
		whole := r.Clone(r.Context())
		wq := whole.URL.Query()
		wq.Del("key-marker")
		wq.Del("version-id-marker")
		whole.URL.RawQuery = wq.Encode()
		vp, err := parseVersions(e.f.serve(whole, key).Body.Bytes())
		if err != nil {
			t.Error(err)
			return false
		}
		es := vp.Entries
		if i := slices.IndexFunc(es, func(v version) bool { return v.Key != k }); i > 1 {
			es = slices.Insert(slices.Delete(slices.Clone(es), i, i+1), 1, es[i])
		}
		at, _ := strconv.Atoi(strings.TrimPrefix(q.Get("key-marker"), "m"))
		fmt.Fprintf(w, "<ListVersionsResult><EncodingType>url</EncodingType><IsTruncated>%v</IsTruncated>", at+1 < len(es))
		if at+1 < len(es) {
			fmt.Fprintf(w, "<NextKeyMarker>m%d</NextKeyMarker><NextVersionIdMarker>x</NextVersionIdMarker>", at+1)
		}
		if at < len(es) {
			v := es[at]
			fmt.Fprintf(w, "<Version><Key>%s</Key><VersionId>%s</VersionId><IsLatest>false</IsLatest></Version>", url.QueryEscape(v.Key), v.ID)
		}
		fmt.Fprint(w, "</ListVersionsResult>")
		return true
	})
	left := e.cleanup(t)
	e.f.setAnswer(nil)
	// kx, under the run's prefix and not the run's, is named, not deleted.
	if len(left) != 1 || !strings.Contains(left[0], strconv.Quote(k+"x")) || !strings.Contains(left[0], "not deleted") {
		t.Errorf("cleanup left %v, want only kx named", left)
	}
	e.f.mu.Lock()
	delete(e.f.buckets["vbkt"].objs, e.f.id(k+"x"))
	e.f.mu.Unlock()
	e.assertNothingLeft(t, nil)
}
