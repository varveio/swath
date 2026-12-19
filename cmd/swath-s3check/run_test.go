// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"slices"
	"strings"
	"testing"
)

// TestPreflightRefuses: the preflight stops a run before anything is
// written where a lost write's recovery could delete what is not the
// run's: a versions bucket without versioning, or a run prefix that holds
// a version (on the versions bucket, or behind a delete marker on the
// other). Credentials that may list but not write fail it too.
func TestPreflightRefuses(t *testing.T) {
	for _, c := range []struct {
		name  string
		setup func(e *env)
	}{
		{"versioning off", func(e *env) { e.f.buckets["vbkt"].versioned = false }},
		{"versions bucket holds a version", func(e *env) { e.f.put(e.f.buckets["vbkt"], e.r.root+"preflight", []byte("old")) }},
		{"a version behind a marker", func(e *env) {
			b := e.f.buckets["bkt"]
			b.versioned = true
			e.f.put(b, e.r.root+"old", []byte("old"))
			e.f.handle(httptest.NewRecorder(), httptest.NewRequest(http.MethodDelete, "/bkt/"+e.r.root+"old", nil), "bkt", e.r.root+"old")
		}},
		{"no write access", func(e *env) {
			e.f.answer = func(w http.ResponseWriter, r *http.Request, key string) bool {
				if r.Method == http.MethodPut {
					xmlError(w, 403, "AccessDenied")
					return true
				}
				return false
			}
		}},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.mu.Lock()
			c.setup(e)
			puts := e.f.puts
			e.f.mu.Unlock()
			if err := e.r.preflight(context.Background()); err == nil {
				t.Error("the preflight passed")
			}
			if e.f.puts > puts {
				t.Errorf("%d PUTs were stored before the preflight refused", e.f.puts-puts)
			}
		})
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
			err := e.r.unused(context.Background(), e.stores[bucketStore], false)
			if c.pass && err != nil {
				t.Errorf("a store that does not list versions failed the preflight: %v", err)
			}
			if !c.pass && err == nil {
				t.Errorf("a %d versions listing passed the preflight as an empty prefix", c.status)
			}
		})
	}
}

// TestDeviationKeptAfterError: a check that finds a deviation and then
// cannot finish keeps the deviation, with the error beside it, and the run
// exits 2 (LocalStack 4.14's token-resume: keys missing, then a 500).
func TestDeviationKeptAfterError(t *testing.T) {
	e := newEnv(t, quirks{})
	lossy := check{id: "lossy", run: func(t *checkRun) error {
		t.deviate(silent, "2 missing")
		return errors.New("500 InternalError")
	}}
	res := e.r.run(context.Background(), []check{lossy})
	if res[0].Verdict != deviates || res[0].Severity != silent || res[0].Error == "" {
		t.Errorf("got %s %s %q, want deviates silent with the error", res[0].Verdict, res[0].Severity, res[0].Error)
	}
	if got := checksExit(res); got != 2 {
		t.Errorf("exit %d, want 2: the check did not finish", got)
	}
}

// TestPreflightBucketVersioning: the preflight asks --bucket for its
// versioning status. A versioned --bucket is named (a plain delete there
// only hides a version), and must then list the versions under the run's
// prefix: a 501, which passes on a bucket without versioning, fails it. A
// refused question is no error.
func TestPreflightBucketVersioning(t *testing.T) {
	for _, c := range []struct {
		name                string
		versioned, refuse   bool
		versions501, passes bool
		want                string
		objects             bool // ?versions answers an object listing
	}{
		{"versioned", true, false, false, true, "Enabled", false},
		{"versioned, versions 501", true, false, true, false, "Enabled", false},
		{"unversioned, versions 501", false, false, true, true, "", false},
		{"versioned, versions an object listing", true, false, false, false, "Enabled", true},
		{"unversioned, versions an object listing", false, false, false, true, "", true},
		{"status refused", false, true, false, true, "", false},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.mu.Lock()
			e.f.buckets["bkt"].versioned = c.versioned
			e.f.mu.Unlock()
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				q := r.URL.Query()
				switch {
				case !strings.HasPrefix(r.URL.Path, "/bkt") || key != "":
				case c.refuse && q.Has("versioning"):
					xmlError(w, 403, "AccessDenied")
					return true
				case c.versions501 && q.Has("versions"):
					xmlError(w, 501, "NotImplemented")
					return true
				case c.objects && q.Has("versions"):
					fmt.Fprint(w, "<ListBucketResult><IsTruncated>false</IsTruncated></ListBucketResult>")
					return true
				}
				return false
			})
			err := e.r.preflight(context.Background())
			if (err == nil) != c.passes || e.r.bucketVersioning != c.want {
				t.Errorf("preflight %v, versioning %q; want passes=%v, %q", err, e.r.bucketVersioning, c.passes, c.want)
			}
		})
	}
}

// TestRunCountsWhatSentIt: the preflight's requests are counted apart from
// the checks', each check's are its exchanges, and every request a store
// sent is one or the other; a check records its group and how long it
// took.
func TestRunCountsWhatSentIt(t *testing.T) {
	e := newEnv(t, quirks{})
	if err := e.r.preflight(context.Background()); err != nil {
		t.Fatal(err)
	}
	if e.r.preflightRequests == 0 || e.r.preflightRequests != sentBy(e.r.bucket, e.r.vers) {
		t.Errorf("the preflight counted %d requests; the stores sent %d", e.r.preflightRequests, sentBy(e.r.bucket, e.r.vers))
	}
	res := e.check(t, "order-prefix-key")
	if res.Requests != len(res.Exchanges) || e.r.preflightRequests+res.Requests != sentBy(e.r.bucket, e.r.vers) {
		t.Errorf("the check counted %d requests, %d exchanges; the stores sent %d after the preflight's %d", res.Requests, len(res.Exchanges), sentBy(e.r.bucket, e.r.vers), e.r.preflightRequests)
	}
	if res.Group != orderGroup || res.Seconds <= 0 {
		t.Errorf("group %q, %v seconds", res.Group, res.Seconds)
	}
}

// TestListingNotJudged: a listing the store answers with a server error
// that outlasts the retries, while a listing of the check's prefix
// answers, is not judged (a note citing it) and the check goes on: after a
// deviation the check deviates, and the run exits 1 (LocalStack 4.14's
// token-resume, a hosted store's delimiter-spellings); alone it leaves the
// check skipped by the store, exit 0. A store that answers the control
// listing with a server error too is down: an error of the run, exit 2.
func TestListingNotJudged(t *testing.T) {
	for _, c := range []struct {
		name     string
		q        quirks
		outage   bool
		verdict  verdict
		severity severity
		exit     int
	}{
		{"after a deviation", quirks{minioFolder: true}, false, deviates, silent, 1},
		{"alone", quirks{}, false, skipped, "", 0},
		{"the store down", quirks{}, true, failed, "", 2},
	} {
		t.Run(c.name, func(t *testing.T) {
			e := newEnv(t, c.q)
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				q := r.URL.Query()
				if r.Method == http.MethodGet && q.Get("list-type") == "2" && (strings.HasSuffix(q.Get("start-after"), "/a/1") || c.outage && q.Get("max-keys") == "1") {
					xmlError(w, 500, "InternalError")
					return true
				}
				return false
			})
			res := e.check(t, "start-after-in-folder")
			e.f.setAnswer(nil)
			e.cleanup(t)
			if res.Verdict != c.verdict || res.Severity != c.severity || checksExit([]*result{res}) != c.exit {
				t.Fatalf("got %s %s %v %q, exit %d; want %s %s, exit %d", res.Verdict, res.Severity, texts(res), res.Error, checksExit([]*result{res}), c.verdict, c.severity, c.exit)
			}
			if c.outage {
				return
			}
			notes := slices.DeleteFunc(slices.Clone(res.Findings), func(f finding) bool { return f.Severity != remark || len(f.Exchanges) == 0 })
			if len(notes) != 1 || res.Exchanges[notes[0].Exchanges[0]].Status != 500 || !strings.Contains(notes[0].Text, "500 InternalError") {
				t.Errorf("the listing not judged: %+v", notes)
			}
			if c.verdict == skipped && res.SkippedBy != skippedByStore {
				t.Errorf("skipped by %q, want the store", res.SkippedBy)
			}
			// Each output shows it as what it is, with its exchange.
			var line strings.Builder
			checkLines(&line, "", res, false)
			_, cases := parseJUnit(t, &receipt{Started: nowForTest, Completed: true, Results: []*result{res}}, nil)
			report := renderReceipt(t, &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com", Region: "r", Bucket: "b",
				Prefix: e.r.root, Completed: true, Cleanup: cleaned{State: cleanedUp}, Results: []*result{res}})
			at := fmt.Sprintf("exchange %d", notes[0].Exchanges[0]+1)
			for what, want := range map[string]string{
				"the console": line.String(), "JUnit": cases["start-after/start-after-in-folder"],
				"the report's headline": strings.SplitN(report, "\n\n", 3)[1], "the report": report,
			} {
				sub := map[string]string{"the console": map[bool]string{true: "not judged: this listing answers 500 InternalError", false: "(+2 more)"}[c.verdict == skipped],
					"JUnit": "not judged: this listing answers 500 InternalError", "the report's headline": "1 listing not judged",
					"the report": "not judged**: this listing answers 500 InternalError"}[what]
				if what == "the report" && c.verdict == skipped {
					sub = "- `start-after-in-folder`: not judged: this listing answers 500 InternalError, while a listing of the check's prefix answers (" + at + ": GET "
				}
				if what == "the report" && c.verdict != skipped {
					sub += ", while a listing of the check's prefix answers (" + at + ")"
				}
				if !strings.Contains(want, sub) {
					t.Errorf("%s lacks %q:\n%s", what, sub, want)
				}
			}
		})
	}
}
