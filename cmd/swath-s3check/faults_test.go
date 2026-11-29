// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"encoding/base64"
	"errors"
	"fmt"
	"net/http"
	"net/http/httptest"
	"net/url"
	"path/filepath"
	"slices"
	"strings"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
	v4 "github.com/aws/aws-sdk-go-v2/aws/signer/v4"
)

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

// TestCleanupLostVersionedPut: a PUT to a versioned bucket that succeeds
// with its answer lost leaves a version the journal has no id for. The
// cleanup must still delete it (or name it), whether or not another
// version of the key was recorded.
func TestCleanupLostVersionedPut(t *testing.T) {
	for _, acked := range []int{0, 1} {
		t.Run(fmt.Sprintf("%d acknowledged before", acked), func(t *testing.T) {
			e := newEnv(t, quirks{})
			tt := &checkRun{ctx: context.Background(), bucket: e.stores["bucket"], vers: e.stores["versions"], prefix: e.r.root + "lost/",
				res: &result{}, j: e.j, scrub: e.r.scrub}
			k := tt.key("k")
			for range acked {
				if _, err := tt.put(tt.vers, k, []byte("acked"), nil); err != nil {
					t.Fatal(err)
				}
			}
			e.f.setDrop(func(r *http.Request, key string) bool { return r.Method == http.MethodPut })
			if _, err := tt.put(tt.vers, k, []byte("lost"), nil); err == nil {
				t.Fatal("the dropped PUT answered")
			}
			e.f.setDrop(nil)
			e.assertNothingLeft(t, e.cleanup(t))
		})
	}
}

// TestPlantFailuresAreNotConforms: a fixture the store failed to write (a
// server error) is no evidence: the check is an error, never conforms.
func TestPlantFailuresAreNotConforms(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut && strings.Contains(key, "/order-prefix-key/") {
			xmlError(w, 500, "InternalError")
			return true
		}
		return false
	})
	if res := e.check(t, "order-prefix-key"); res.Verdict != failed {
		t.Errorf("order-prefix-key on a store that failed every PUT: %s %v %s", res.Verdict, res.Findings, res.Error)
	}
}

// TestNoWriteAccessFailsSetup: credentials that may list but not write
// fail the preflight, before any check claims anything.
func TestNoWriteAccessFailsSetup(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut {
			xmlError(w, 403, "AccessDenied")
			return true
		}
		return false
	})
	if err := e.r.preflight(context.Background()); err == nil {
		t.Error("the preflight passed with credentials that cannot write")
	}
}

// TestCompleteWithEmbeddedError: CompleteMultipartUpload may answer 200
// with an <Error> body. That is a failed completion: the check is an error
// and the cleanup still aborts the upload.
func TestCompleteWithEmbeddedError(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPost && r.URL.Query().Has("uploadId") {
			fmt.Fprint(w, "<Error><Code>InternalError</Code><Message>We encountered an internal error.</Message></Error>")
			return true
		}
		return false
	})
	if res := e.check(t, "overwrite-order"); res.Verdict != failed {
		t.Errorf("overwrite-order after a failed completion: %s %v %s", res.Verdict, res.Findings, res.Error)
	}
	e.f.setAnswer(nil)
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestLostInitiation: a CreateMultipartUpload that succeeds with its
// answer lost leaves an upload the journal has no id for; the cleanup must
// still abort it (or name it).
func TestLostInitiation(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setDrop(func(r *http.Request, key string) bool {
		return r.Method == http.MethodPost && r.URL.Query().Has("uploads")
	})
	if res := e.check(t, "overwrite-order"); res.Verdict != failed {
		t.Errorf("overwrite-order after a lost initiation: %s %v %s", res.Verdict, res.Findings, res.Error)
	}
	e.f.setDrop(nil)
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestScrubErrorsAndRawBodies: a transport error names the request URL,
// and a body that is not UTF-8 is kept as base64; neither may carry the
// access key id or an account id into a receipt.
func TestScrubErrorsAndRawBodies(t *testing.T) {
	const acct = "0123456789abcdef0123456789abcdef"
	scrub := scrubber(secretsOf(canary), []string{acct})
	r := &request{Method: http.MethodGet, Query: [][2]string{{"prefix", "\xc3"}}}
	e := record(r, nil, errors.New(`Get "https://`+acct+`.r2.cloudflarestorage.com/b?list-type=2": i/o timeout`), scrub)
	if strings.Contains(e.Error, acct) {
		t.Errorf("the account id survives in a transport error: %s", e.Error)
	}
	body := "\xff<Error><Code>SignatureDoesNotMatch</Code><AWSAccessKeyId>" + canary + "</AWSAccessKeyId><HostId>" + acct + "</HostId></Error>"
	e = record(r, &response{Status: 403, Header: http.Header{}, Body: []byte(body)}, nil, scrub)
	raw := e.Body
	if e.Base64 {
		b, err := base64.StdEncoding.DecodeString(e.Body)
		if err != nil {
			t.Fatal(err)
		}
		raw = string(b)
	}
	for _, leak := range []string{canary, acct} {
		if strings.Contains(raw, leak) {
			t.Errorf("%q survives in a body that is not UTF-8", leak)
		}
	}
}

// TestCleanupTwice: a journal cleaned up once is clean the second time,
// on a store that answers 400 for a version it no longer has: "gone" is
// asked of the store, not taken from the 400.
func TestCleanupTwice(t *testing.T) {
	e := newEnv(t, quirks{gone400: true})
	if res := e.check(t, "versions-order"); res.Verdict != conforms {
		t.Fatalf("versions-order: %s %v %s", res.Verdict, res.Findings, res.Error)
	}
	e.assertNothingLeft(t, e.cleanup(t))
	if left := e.cleanup(t); len(left) > 0 {
		t.Errorf("the second cleanup of the same journal left %v", left)
	}
}

// TestTimeoutIsAFinding: a listing the store never answers is a finding
// (stop), not an error: R2 hung on one. The request is held, and the
// client's deadline fires.
func TestTimeoutIsAFinding(t *testing.T) {
	e := newEnv(t, quirks{})
	release := make(chan struct{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodGet && r.URL.Query().Get("list-type") == "2" && strings.Contains(r.URL.Query().Get("prefix"), "order-prefix-key") {
			e.f.mu.Unlock() // hold this request, not the fake
			<-release
			e.f.mu.Lock()
			return true
		}
		return false
	})
	defer close(release)
	e.r.bucket.http = httpClient(200 * time.Millisecond)
	e.r.timeout = 200 * time.Millisecond
	res := e.check(t, "order-prefix-key")
	if res.Verdict != deviates || res.Severity != stop || !strings.Contains(strings.Join(res.Findings, " "), "no answer") {
		t.Errorf("a listing that is never answered: %s %v %s", outcome(res), res.Findings, res.Error)
	}
}

// TestPhases: planting once (-plant-only), judging later from its journal
// (-read-only -journal) and cleaning up (-cleanup) gives the verdicts a
// full run gives, also on stores that refuse some fixture keys, and
// leaves nothing behind.
func TestPhases(t *testing.T) {
	for _, c := range []struct {
		name string
		q    quirks
	}{{"s3", quirks{}}, {"b2Control", quirks{b2Control: true}}, {"r2Dots", quirks{r2Dots: true}}, {"tigrisTextTokens", quirks{tigrisTextTokens: true}}} {
		t.Run(c.name, func(t *testing.T) {
			want := map[string]string{} // a full run's verdicts on the checks that only list
			for _, res := range runOnFake(t, c.q, false).order {
				if !slices.ContainsFunc(catalog(1), func(k check) bool { return k.id == res.ID && (k.writes || k.versions) }) {
					want[res.ID] = outcome(res)
				}
			}
			e := newEnv(t, c.q)
			e.r.vers = nil
			e.r.phase = plantOnly
			ctx := context.Background()
			if err := e.r.preflight(ctx); err != nil {
				t.Fatal(err)
			}
			for _, res := range e.r.run(ctx, catalog(1)) {
				if _, judged := want[res.ID]; judged && res.Verdict != planted && res.Verdict != skipped {
					t.Errorf("plant-only %s: %s %s", res.ID, res.Verdict, res.Error)
				}
			}
			es, err := readJournal(e.jpath)
			if err != nil {
				t.Fatal(err)
			}
			stored, root := storedKeys(es)
			if root != e.r.root {
				t.Fatalf("the journal names the prefix %q, the run's is %q", root, e.r.root)
			}
			judge := &runner{bucket: e.r.bucket, root: root, j: nil, scrub: e.r.scrub, timeout: e.r.timeout, phase: readOnly, stored: stored}
			if err := judge.preflight(ctx); err != nil {
				t.Fatal(err)
			}
			for _, res := range judge.run(ctx, catalog(1)) {
				if w, judged := want[res.ID]; judged && outcome(res) != w {
					t.Errorf("read-only %s: %s %v %s; the full run: %s", res.ID, outcome(res), res.Findings, res.Error, w)
				}
			}
			e.assertNothingLeft(t, e.cleanup(t))
		})
	}
}
