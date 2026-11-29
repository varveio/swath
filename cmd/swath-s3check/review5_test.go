// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"
)

// TestInvalidPrefixThrottled: a 429 or SlowDown to the invalid-UTF-8
// prefix is the store asking for less, not a refusal of the prefix. The
// check must not call that conforming.
func TestInvalidPrefixThrottled(t *testing.T) {
	for _, c := range []struct {
		status int
		code   string
	}{{429, "TooManyRequests"}, {400, "SlowDown"}} {
		t.Run(c.code, func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				if r.Method != http.MethodGet || key != "" || !strings.Contains(r.URL.RawQuery, "%C3") || strings.Contains(r.URL.RawQuery, "%C3%") {
					return false
				}
				xmlError(w, c.status, c.code)
				return true
			})
			if res := e.check(t, "prefix-invalid-utf8"); res.Verdict == conforms {
				t.Errorf("a throttled probe was judged conforming")
			}
		})
	}
}

// TestVersionsMarkerBudget: an endpoint that answers one short entry and a
// fresh, long version marker on each truncated page must not make the walk
// hold every marker it followed past the budget.
func TestVersionsMarkerBudget(t *testing.T) {
	e := newEnv(t, quirks{})
	long := strings.Repeat("v", 256<<10)
	page := 0
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodGet || !r.URL.Query().Has("versions") {
			return false
		}
		page++
		fmt.Fprintf(w, "<ListVersionsResult><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated><NextKeyMarker>%sk</NextKeyMarker><NextVersionIdMarker>%s%06d</NextVersionIdMarker><Version><Key>%sk</Key><VersionId>1</VersionId><IsLatest>true</IsLatest></Version></ListVersionsResult>",
			r.URL.Query().Get("prefix"), long, page, r.URL.Query().Get("prefix"))
		return true
	})
	tt := e.writer("vb")
	_, err := tt.walkVersions(1)
	if err == nil || tt.res.Verdict != deviates {
		t.Errorf("got %v, %s", err, tt.res.Verdict)
	}
	if page*len(long) > 2*maxWalkBytes {
		t.Errorf("the walk followed %d pages (%d MiB of markers) before it stopped", page, page*len(long)>>20)
	}
}

// TestVersionsKindInIdentity: an endpoint that lists a delete marker as a
// version, same key, id and place, has not listed the same entries.
func TestVersionsKindInIdentity(t *testing.T) {
	tt := &T{res: &result{}}
	got := []version{{Key: "k", ID: "2"}, {Key: "k", ID: "1"}}
	want := []version{{Key: "k", ID: "2", Marker: true}, {Key: "k", ID: "1"}}
	if tt.sameEntries(1, got, want) {
		t.Error("a delete marker listed as a version counted as the same entry")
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
			name, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
			plain := r.Clone(r.Context())
			plain.Header.Del("If-Match")
			e.f.handle(httptest.NewRecorder(), plain, name, key)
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
	e.f.put(b, key, []byte("k"), 0)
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
	err := c.clean(e.stores["bucket"], key, &plan{plain: true})
	if held := e.left(); len(held) > 0 && err == nil {
		t.Errorf("the key was called clean while the store holds %v", held)
	}
}

// TestReadOnlyCommandKeepsSelection: the command printed after
// -plant-only judges the checks that planted, with the same corpus.
func TestReadOnlyCommandKeepsSelection(t *testing.T) {
	o := &options{endpoint: "https://e", region: "r", bucket: "b", only: "max-keys-cap,order-random", skip: "metadata", costly: true, seed: 7}
	got := o.readOnlyCommand("j")
	for _, want := range []string{"-run max-keys-cap,order-random", "-skip metadata", "-costly", "-seed 7"} {
		if !strings.Contains(got, want) {
			t.Errorf("%q lacks %q", got, want)
		}
	}
	if d := (&options{seed: defaultSeed}).readOnlyCommand("j"); strings.Contains(d, "-seed") || strings.Contains(d, "-costly") {
		t.Errorf("defaults are carried: %q", d)
	}
}

// TestReceiptJournalAlias: -receipt names the journal through a directory
// alias, and the journal does not exist yet, so the paths compare unequal
// before it is made. Once made they are one file: the run must stop
// before writing, and the journal must still read as a journal.
func TestReceiptJournalAlias(t *testing.T) {
	e := newEnv(t, quirks{})
	dir := t.TempDir()
	real := filepath.Join(dir, "real")
	if err := os.Mkdir(real, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.Symlink(real, filepath.Join(dir, "alias")); err != nil {
		t.Skip("no symlinks:", err)
	}
	jpath := filepath.Join(real, "run.journal")
	puts := e.putsTo("bkt")
	t.Setenv("AWS_ACCESS_KEY_ID", canary)
	t.Setenv("AWS_SECRET_ACCESS_KEY", "secret")
	t.Setenv("AWS_SESSION_TOKEN", "")
	t.Setenv("AWS_PROFILE", "")
	t.Setenv("AWS_CONFIG_FILE", "/nonexistent")
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", "/nonexistent")
	o := &options{endpoint: e.stores["bucket"].endpoint.String(), region: "us-east-1", bucket: "bkt", prefix: "swath-s3check/",
		plantOnly: true, only: "order-prefix-key", journal: jpath, receipt: filepath.Join(dir, "alias", "run.journal"), timeout: 5 * time.Second, seed: defaultSeed}
	var out bytes.Buffer
	if code := o.main(io.MultiWriter(&out, io.Discard)); code == 0 {
		t.Errorf("the run went ahead: %s", out.String())
	}
	if _, err := readJournal(jpath); err != nil {
		t.Errorf("the journal no longer reads: %v", err)
	}
	if n := puts.Load(); n > 0 {
		t.Errorf("%d PUTs sent", n)
	}
}

// TestMaxKeysCapContinuation: a continuation page over 1,000 keys (here
// the store answers it with the whole fixture again) is the deviation, as
// a first page over 1,000 is.
func TestMaxKeysCapContinuation(t *testing.T) {
	e := newEnv(t, quirks{tigrisMaxKeys: true})
	over := false
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodGet || key != "" || r.URL.Query().Get("list-type") != "2" {
			return false
		}
		q := r.URL.Query()
		if q.Get("continuation-token") == "" {
			q.Set("max-keys", "1000")
		} else {
			q.Del("continuation-token")
		}
		r.URL.RawQuery = q.Encode()
		name, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		rec := httptest.NewRecorder()
		e.f.handle(rec, r, name, key)
		if bytes.Count(rec.Body.Bytes(), []byte("<Contents>")) > 1000 {
			over = true
		}
		w.WriteHeader(rec.Code)
		w.Write(rec.Body.Bytes())
		return true
	})
	res := e.check(t, "max-keys-cap")
	if !over {
		t.Fatal("no continuation page over 1,000 keys was sent")
	}
	found := false
	for _, f := range res.Findings {
		found = found || strings.Contains(f, "page 2 holds 1001 keys")
	}
	if !found {
		t.Errorf("the page over the cap is not named: %s %v", res.Verdict, res.Findings)
	}
}
