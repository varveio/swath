// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"fmt"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
)

// TestVersionsAfterStop: a versions walk that stops early at one page size
// is a finding, and the other page sizes are still checked.
func TestVersionsAfterStop(t *testing.T) {
	e := newEnv(t, quirks{})
	var small atomic.Int32
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		q := r.URL.Query()
		if key != "" || !q.Has("versions") || !strings.Contains(q.Get("prefix"), "/versions-order/") {
			return false
		}
		if q.Get("max-keys") == "1000" {
			fmt.Fprint(w, "<ListVersionsResult><IsTruncated>true</IsTruncated></ListVersionsResult>")
			return true
		}
		small.Add(1)
		return false
	})
	res := e.check(t, "versions-order")
	if res.Verdict != deviates || small.Load() == 0 {
		t.Errorf("versions-order: %s %v %s; %d listings at the other page sizes", res.Verdict, res.Findings, res.Error, small.Load())
	}
}

// TestVersionsMembershipFirst: when a versions listing leaves entries out
// or renames them, versions-interleave and versions-latest say so, and do
// not judge the order or the latest flags of entries that are not there.
func TestVersionsMembershipFirst(t *testing.T) {
	for _, c := range []struct{ id, not string }{
		{"versions-interleave", "not one sequence"},
		{"versions-latest", "no entry marked latest"},
	} {
		t.Run(c.id, func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.setAnswer(renameVersionKeys(e))
			res := e.check(t, c.id)
			f := strings.Join(res.Findings, " | ")
			if res.Verdict != deviates || res.Severity != silent || !strings.Contains(f, "missing") {
				t.Errorf("got %s %s %q, want the missing entries, deviates silent", res.Verdict, res.Severity, f)
			}
			if strings.Contains(f, c.not) {
				t.Errorf("judged entries that were not there: %q", f)
			}
			e.f.setAnswer(nil)
			e.cleanup(t)
		})
	}
}

// TestVersionsKindInIdentity: an endpoint that lists a delete marker as a
// version, same key, id and place, has not listed the same entries.
func TestVersionsKindInIdentity(t *testing.T) {
	tt := &checkRun{res: &result{}}
	got := []version{{Key: "k", ID: "2"}, {Key: "k", ID: "1"}}
	want := []version{{Key: "k", ID: "2", Marker: true}, {Key: "k", ID: "1"}}
	if tt.sameEntries(1, got, want) {
		t.Error("a delete marker listed as a version counted as the same entry")
	}
}

// TestVersionsWriteOutcomeUnknown: a versions-bucket PUT answered 500 may
// have made a version (here it did), so the retry that succeeds leaves one
// the checker has no id for, and a correct listing would show an "extra"
// entry. The fixture is then not known: the check is an error, not a
// deviation, and the cleanup still removes the unrecorded version.
func TestVersionsWriteOutcomeUnknown(t *testing.T) {
	defer func(p time.Duration) { patience = p }(patience)
	patience = 200 * time.Millisecond // the PUT is sent again, and the second succeeds
	e := newEnv(t, quirks{})
	answered := false
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if answered || r.Method != http.MethodPut || !strings.HasSuffix(key, "/versions-order/m") {
			return false
		}
		answered = true
		e.f.serve(r, key) // stored, and answered as failed
		xmlError(w, 500, "InternalError")
		return true
	})
	res := e.check(t, "versions-order")
	if res.Verdict != failed || len(res.Findings) > 0 {
		t.Errorf("got %s %v %q, want an error and no findings", res.Verdict, res.Findings, res.Error)
	}
	e.f.setAnswer(nil)
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestVersionsExpectedOrder: the order versions-order expects and the order
// the fake lists are both S3's, written out here by hand from the history
// rather than from either: keys in byte order, each key's newest first,
// the newest marked latest. A step is the history's n-th write (the fake's
// version ids grow with each write).
func TestVersionsExpectedOrder(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("order")
	want, err := tt.writeHistory()
	if err != nil {
		t.Fatal(err)
	}
	got, err := tt.walkVersions(1000)
	if err != nil {
		t.Fatal(err)
	}
	var ids []string
	for _, v := range want {
		ids = append(ids, v.ID)
	}
	slices.Sort(ids)
	render := func(vs []version) []string {
		var out []string
		for _, v := range vs {
			s := fmt.Sprintf("%q %d", tt.rel(v.Key), slices.Index(ids, v.ID))
			if v.Marker {
				s += " marker"
			}
			if v.Latest {
				s += " latest"
			}
			out = append(out, s)
		}
		return out
	}
	s3 := []string{
		`"a" 1 latest`, `"a" 0`,
		`"b" 3 marker latest`, `"b" 2`,
		`"d" 6 latest`, `"d" 5 marker`, `"d" 4`,
		`"m" 12 latest`, `"m" 11`, `"m" 10`, `"m" 9`, `"m" 8`, `"m" 7`,
		`"x\x01" 14 latest`, `"x\x01" 13`,
		`"x\x01a" 15 latest`,
		`"x-" 16 latest`,
	}
	if w := render(want); !slices.Equal(w, s3) {
		t.Errorf("versions-order expects\n  %q\nS3 lists\n  %q", w, s3)
	}
	if g := render(got); !slices.Equal(g, s3) {
		t.Errorf("the fake lists\n  %q\nS3 lists\n  %q", g, s3)
	}
	e.assertNothingLeft(t, e.cleanup(t))
}

// editVersions passes versions listings at max-keys 1000 through the fake
// and lets edit change the answer.
func editVersions(e *env, edit func(body []byte) []byte) func(w http.ResponseWriter, r *http.Request, key string) bool {
	return func(w http.ResponseWriter, r *http.Request, key string) bool {
		if key != "" || !r.URL.Query().Has("versions") || r.URL.Query().Get("max-keys") != "1000" {
			return false
		}
		rec := e.f.serve(r, key)
		w.WriteHeader(rec.Code)
		w.Write(edit(rec.Body.Bytes()))
		return true
	}
}

// firstTwo is body with fn applied to its first two Version elements.
func firstTwo(body []byte, fn func(a, b []byte) ([]byte, []byte)) []byte {
	const end = "</Version>"
	i := bytes.Index(body, []byte("<Version>"))
	j := i + bytes.Index(body[i:], []byte(end)) + len(end)
	k := j + bytes.Index(body[j:], []byte(end)) + len(end)
	a, b := fn(slices.Clone(body[i:j]), slices.Clone(body[j:k]))
	return slices.Concat(body[:i], a, b, body[k:])
}

// TestVersionsOrderWithinKey: a listing that sends a key's versions oldest
// first, every entry there, breaks the order S3 documents: deviates stop.
func TestVersionsOrderWithinKey(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(editVersions(e, func(body []byte) []byte {
		return firstTwo(body, func(a, b []byte) ([]byte, []byte) { return b, a }) // the two versions of "a"
	}))
	res := e.check(t, "versions-order")
	if f := strings.Join(res.Findings, " | "); res.Verdict != deviates || res.Severity != stop || !strings.Contains(f, "max-keys 1000: the versions are not in key order, newest first") {
		t.Errorf("got %s %s %q, want deviates stop: the versions not in order at max-keys 1000", res.Verdict, res.Severity, res.Findings)
	}
	e.f.setAnswer(nil)
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestVersionsLatestWrongID: a listing that marks one entry of a key
// latest, but not its newest, misleads a client about the current object:
// deviates silent.
func TestVersionsLatestWrongID(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(editVersions(e, func(body []byte) []byte {
		flip := func(v []byte) []byte {
			if bytes.Contains(v, []byte("<IsLatest>true")) {
				return bytes.Replace(v, []byte("<IsLatest>true"), []byte("<IsLatest>false"), 1)
			}
			return bytes.Replace(v, []byte("<IsLatest>false"), []byte("<IsLatest>true"), 1)
		}
		return firstTwo(body, func(a, b []byte) ([]byte, []byte) { return flip(a), flip(b) }) // "a": its older version marked latest
	}))
	res := e.check(t, "versions-latest")
	if f := strings.Join(res.Findings, " | "); res.Verdict != deviates || res.Severity != silent || !strings.Contains(f, `max-keys 1000: "a" marks`) || !strings.Contains(f, "latest, its newest is") {
		t.Errorf("got %s %s %q, want deviates silent: \"a\" marks its older version latest", res.Verdict, res.Severity, res.Findings)
	}
	e.f.setAnswer(nil)
	e.assertNothingLeft(t, e.cleanup(t))
}
