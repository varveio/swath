// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

// nowForTest is the time of the tests' runs: their prefix and receipts.
var nowForTest = time.Date(2026, 11, 29, 12, 0, 0, 0, time.UTC)

// canary is the access key id the tests sign with: it must never reach a
// receipt.
const canary = "AKIACANARY0000000000"

// env is a fake store with an unversioned bucket "bkt" and a versioned
// one "vbkt", a journal, and a runner over them: the setting of the fault
// tests.
type env struct {
	f      *fake
	stores map[string]*store
	j      *journal
	jpath  string
	r      *runner
	mk     func(name, bucket string) *store
}

func newEnv(t *testing.T, q quirks) *env {
	t.Helper()
	f := newFake(q, map[string]bool{"bkt": false, "vbkt": true})
	srv := httptest.NewServer(f)
	t.Cleanup(srv.Close)
	u, _ := url.Parse(srv.URL)
	creds := aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: canary, SecretAccessKey: "secret"}, nil
	})
	signer := v4.NewSigner(func(s *v4.SignerOptions) { s.DisableURIPathEscaping = true })
	mk := func(name, bucket string) *store {
		return &store{name: name, http: httpClient(5 * time.Second), signer: signer, creds: creds, endpoint: u, region: "us-east-1", bucket: bucket}
	}
	e := &env{f: f, stores: map[string]*store{"bucket": mk("bucket", "bkt"), "versions": mk("versions", "vbkt")},
		jpath: filepath.Join(t.TempDir(), "run.journal"), mk: mk}
	var err error
	if e.j, err = createJournal(e.jpath, e.stores["bucket"], e.stores["versions"]); err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { _ = e.j.close() }) // an open file keeps Windows from removing the temp dir
	root, _ := runRoot("swath-s3check/", nowForTest, 0xbeef)
	e.r = &runner{bucket: e.stores["bucket"], vers: e.stores["versions"], root: root, j: e.j, scrub: scrubber(secretsOf(canary), nil), timeout: 5 * time.Second}
	return e
}

// check runs one check of the catalog.
func (e *env) check(t *testing.T, id string) *result {
	t.Helper()
	for _, c := range catalog(1) {
		if c.id == id {
			return e.r.run(context.Background(), []check{c})[0]
		}
	}
	t.Fatalf("no check %s", id)
	return nil
}

// cleanup runs the journal's cleanup, as the command does at the end.
func (e *env) cleanup(t *testing.T) []string {
	t.Helper()
	es, err := readJournal(e.jpath)
	if err != nil {
		t.Fatal(err)
	}
	return cleanup(context.Background(), e.stores, es)
}

// left is what the fake still holds: every version, marker and upload.
func (e *env) left() []string {
	e.f.mu.Lock()
	defer e.f.mu.Unlock()
	var out []string
	for name, b := range e.f.buckets {
		for id, vs := range b.objs {
			for _, v := range vs {
				out = append(out, fmt.Sprintf("%s %q %s marker=%v", name, b.spelling[id], v.id, v.marker))
			}
		}
	}
	for id, u := range e.f.uploads {
		out = append(out, fmt.Sprintf("upload %s %q", id, u.key))
	}
	slices.Sort(out)
	return out
}

// assertNothingLeft: the cleanup either deleted everything, or names what
// it could not (it may not certify success while objects remain).
func (e *env) assertNothingLeft(t *testing.T, left []string) {
	t.Helper()
	if held := e.left(); len(held) > 0 {
		t.Errorf("the store still holds %v; the cleanup reported %v", held, left)
	}
	if len(left) > 0 {
		t.Errorf("cleanup left %v", left)
	}
}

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

// putsTo counts the PUTs the fake gets for bucket.
func (e *env) putsTo(bucket string) *atomic.Int32 {
	var n atomic.Int32
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut && strings.HasPrefix(r.URL.Path, "/"+bucket+"/") {
			n.Add(1)
		}
		return false
	})
	return &n
}

// renameVersionKeys answers versions listings with each C0 control 0x01
// in a key as U+FFFD (versitygw, 2026-11-29).
func renameVersionKeys(e *env) func(w http.ResponseWriter, r *http.Request, key string) bool {
	return func(w http.ResponseWriter, r *http.Request, key string) bool {
		if key != "" || !r.URL.Query().Has("versions") {
			return false
		}
		rec := e.f.serve(r, key)
		w.WriteHeader(rec.Code)
		w.Write(bytes.ReplaceAll(rec.Body.Bytes(), []byte("%01"), []byte("%EF%BF%BD")))
		return true
	}
}

// fakeRun is the whole catalog (the costly checks too) run against a
// fake with quirks q, and the fake after the cleanup.
type fakeRun struct {
	results map[string]*result
	order   []*result
	left    []string
	f       *fake
	root    string
}

// runOnFake runs the catalog against newEnv's fake with quirks q (without
// the versioned bucket unless versions), then the cleanup; each hook runs
// on the fake after the preflight.
func runOnFake(t *testing.T, q quirks, versions bool, hooks ...func(*fake)) fakeRun {
	t.Helper()
	e := newEnv(t, q)
	if !versions {
		delete(e.stores, "versions")
		e.r.vers = nil
	}
	ctx := context.Background()
	if err := e.r.preflight(ctx); err != nil {
		t.Fatal(err)
	}
	for _, h := range hooks {
		e.f.mu.Lock()
		h(e.f)
		e.f.mu.Unlock()
	}
	results := e.r.run(ctx, catalog(1))
	run := fakeRun{results: map[string]*result{}, order: results, left: e.cleanup(t), f: e.f, root: e.r.root}
	for _, res := range results {
		run.results[res.ID] = res
	}
	return run
}

// outcome is a result's verdict and, for a deviation, its severity.
func outcome(r *result) string {
	if r.Verdict == deviates {
		return string(r.Verdict) + " " + string(r.Severity)
	}
	return string(r.Verdict)
}
