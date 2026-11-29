// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"
)

// walkCheck lists the check's prefix to its end, and nothing else.
var walkCheck = check{id: "walk", run: func(t *T) error {
	_, _, err := t.walk(listQuery{Prefix: t.prefix})
	if errors.Is(err, errStopped) {
		return nil // recorded
	}
	return err
}}

// listAnswer passes ListObjectsV2 requests through the fake and lets edit
// change the answer; other requests go to the fake as they are.
func listAnswer(e *env, edit func(r *http.Request, body []byte) []byte) func(w http.ResponseWriter, r *http.Request, key string) bool {
	return func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodGet || key != "" || r.URL.Query().Get("list-type") != "2" {
			return false
		}
		name, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		rec := httptest.NewRecorder()
		e.f.handle(rec, r, name, key)
		w.WriteHeader(rec.Code)
		w.Write(edit(r, rec.Body.Bytes()))
		return true
	}
}

// TestFinalPageWithToken: a page that says it is final but carries a
// continuation token is inconsistent. A client that follows IsTruncated
// stops; one that follows the token goes on. Neither is told the truth, so
// the walk stops on it rather than certify the listing.
func TestFinalPageWithToken(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(listAnswer(e, func(_ *http.Request, b []byte) []byte {
		return bytes.Replace(b, []byte("<IsTruncated>false</IsTruncated>"),
			[]byte("<IsTruncated>false</IsTruncated><NextContinuationToken>more</NextContinuationToken>"), 1)
	}))
	res := e.r.run(context.Background(), []check{walkCheck})[0]
	if res.Verdict != deviates || res.Severity != stop {
		t.Errorf("got %s %s %v, want deviates stop", res.Verdict, res.Severity, res.Findings)
	}
}

// TestWalkBudget: a store that ignores the prefix and answers page after
// page of long keys, each with a fresh token, must not make the walk hold
// gigabytes before the page limit: the walk stops at a budget of entry
// bytes, and does not compare what it holds.
func TestWalkBudget(t *testing.T) {
	e := newEnv(t, quirks{})
	long := strings.Repeat("x", 1000)
	page := 0
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodGet || r.URL.Query().Get("list-type") != "2" {
			return false
		}
		page++
		var out bytes.Buffer
		fmt.Fprintf(&out, "<ListBucketResult><EncodingType>url</EncodingType><IsTruncated>true</IsTruncated><KeyCount>100</KeyCount><NextContinuationToken>t%d</NextContinuationToken>", page)
		for i := range 100 {
			fmt.Fprintf(&out, "<Contents><Key>%s%s-%06d-%03d</Key><Size>0</Size></Contents>", r.URL.Query().Get("prefix"), long, page, i)
		}
		out.WriteString("</ListBucketResult>")
		w.Write(out.Bytes())
		return true
	})
	res := e.r.run(context.Background(), []check{walkCheck})[0]
	if res.Verdict != deviates || res.Severity != stop {
		t.Errorf("got %s %s (%d findings), want deviates stop", res.Verdict, res.Severity, len(res.Findings))
	}
	if page*100*1000 > 2*maxWalkBytes {
		t.Errorf("the walk read %d pages (%d MB of keys) before it stopped", page, page/10)
	}
}

// TestMaxKeysCapEveryPage: the cap applies to every page of the walk whose
// result is reported. A store that caps one request and not the next must
// not be called conforming when it sent a page of more than 1,000 keys.
func TestMaxKeysCapEveryPage(t *testing.T) {
	e := newEnv(t, quirks{tigrisMaxKeys: true})
	n, over := 0, false
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodGet || key != "" || r.URL.Query().Get("list-type") != "2" {
			return false
		}
		n++
		if n == 1 { // the first request is capped, as AWS caps
			q := r.URL.Query()
			q.Set("max-keys", "1000")
			r.URL.RawQuery = q.Encode()
		}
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
	if over && res.Verdict != deviates {
		t.Errorf("a page of more than 1,000 keys was sent, and the check says %s", res.Verdict)
	}
}

// tornFile writes half of its first write and fails; later writes succeed.
type tornFile struct {
	bytes.Buffer
	writes int
}

func (f *tornFile) Write(b []byte) (int, error) {
	f.writes++
	if f.writes == 1 {
		f.Buffer.Write(b[:len(b)/2])
		return len(b) / 2, errors.New("no space left on device")
	}
	return f.Buffer.Write(b)
}
func (f *tornFile) Sync() error  { return nil }
func (f *tornFile) Close() error { return nil }

// TestJournalLatchesFailure: an append that wrote part of its line leaves a
// torn tail. Another append after it would make the torn line an interior
// one, which a reader rightly calls corruption, so every cleanup would
// refuse the journal. After one failed append, the journal takes no more.
func TestJournalLatchesFailure(t *testing.T) {
	f := &tornFile{}
	j := &journal{f: f}
	if err := j.add(entry{Op: "put", Key: "a"}); err == nil {
		t.Fatal("the torn append reported success")
	}
	if err := j.add(entry{Op: "put", Key: "b"}); err == nil {
		t.Error("an append after a torn one was accepted")
	}
	if f.writes != 1 {
		t.Errorf("%d writes reached the file, want 1", f.writes)
	}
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

// TestTransportErrorURL: Go's HTTP client names the request's URL in a
// transport error, query and all, percent-encoded, where the scrubber's
// raw-text match cannot find a token holding + or /. The error must not
// carry the query.
func TestTransportErrorURL(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		c, _, err := w.(http.Hijacker).Hijack()
		if err == nil {
			c.Close()
		}
		return true
	})
	const token = "SeCrEt+tok/en=="
	_, err := e.stores["bucket"].send(context.Background(), &request{Method: http.MethodGet, Query: [][2]string{{"list-type", "2"}, {"continuation-token", token}}})
	if err == nil {
		t.Fatal("a closed connection answered")
	}
	if strings.Contains(err.Error(), "SeCrEt") {
		t.Errorf("the transport error carries the query: %v", err)
	}
}

// TestReceiptReplacedPrivate: os.WriteFile keeps an existing file's mode,
// so a receipt written over a 0644 file would be readable by others.
func TestReceiptReplacedPrivate(t *testing.T) {
	p := filepath.Join(t.TempDir(), "r.json")
	if err := os.WriteFile(p, []byte("old"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := (&receipt{}).write(p); err != nil {
		t.Fatal(err)
	}
	fi, err := os.Stat(p)
	if err != nil {
		t.Fatal(err)
	}
	if runtime.GOOS != "windows" && fi.Mode().Perm() != 0o600 { // Windows reports 0666 or 0444
		t.Errorf("receipt mode %v (%v), want 0600", fi.Mode().Perm(), err)
	}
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
