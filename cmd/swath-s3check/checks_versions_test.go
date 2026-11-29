// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"net/http"
	"strings"
	"sync/atomic"
	"testing"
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
	tt := &checkRun{res: &result{}}
	got := []version{{Key: "k", ID: "2"}, {Key: "k", ID: "1"}}
	want := []version{{Key: "k", ID: "2", Marker: true}, {Key: "k", ID: "1"}}
	if tt.sameEntries(1, got, want) {
		t.Error("a delete marker listed as a version counted as the same entry")
	}
}
