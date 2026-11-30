// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"net/http"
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
