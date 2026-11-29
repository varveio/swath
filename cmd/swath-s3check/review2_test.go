// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"fmt"
	"io"
	"net/http"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// TestPlantEmbeddedError: a PUT answered 200 with an <Error> body stored
// nothing; a check on that fixture is an error, never conforms.
func TestPlantEmbeddedError(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut && strings.Contains(key, "/order-prefix-key/") {
			fmt.Fprint(w, "<Error><Code>InternalError</Code></Error>")
			return true
		}
		return false
	})
	if res := e.check(t, "order-prefix-key"); res.Verdict != failed {
		t.Errorf("order-prefix-key on PUTs answered 200 <Error>: %s %v %s", res.Verdict, res.Findings, res.Error)
	}
}

// TestPlantThrottledForever: throttling that never ends is no refusal of
// a key: the check is an error, not skipped.
func TestPlantThrottledForever(t *testing.T) {
	defer func(p time.Duration) { patience = p }(patience)
	patience = 200 * time.Millisecond
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut {
			xmlError(w, 429, "SlowDown")
			return true
		}
		return false
	})
	if res := e.check(t, "order-prefix-key"); res.Verdict != failed {
		t.Errorf("order-prefix-key on a store that throttles every PUT: %s %v %s", res.Verdict, res.Findings, res.Error)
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

// TestPreflightVersionsBucket: the versions bucket is checked (versioning
// on, nothing under the run's prefix) before anything is written to it.
func TestPreflightVersionsBucket(t *testing.T) {
	t.Run("versioning off", func(t *testing.T) {
		e := newEnv(t, quirks{})
		e.f.buckets["vbkt"].versioned = false
		n := e.putsTo("vbkt")
		if err := e.r.preflight(context.Background()); err == nil {
			t.Error("the preflight passed a versions bucket with versioning off")
		}
		if n.Load() > 0 {
			t.Errorf("%d PUTs reached the versions bucket before its versioning was checked", n.Load())
		}
	})
	t.Run("prefix holds versions", func(t *testing.T) {
		e := newEnv(t, quirks{})
		e.f.mu.Lock()
		b := e.f.buckets["vbkt"]
		e.f.put(b, e.r.root+"preflight", []byte("old"), 0)
		e.f.mu.Unlock()
		n := e.putsTo("vbkt")
		if err := e.r.preflight(context.Background()); err == nil {
			t.Error("the preflight passed a versions bucket whose run prefix holds versions")
		}
		if n.Load() > 0 {
			t.Errorf("%d PUTs reached a versions bucket whose run prefix holds versions", n.Load())
		}
	})
}

// TestJournalBound: a journal is replayed only against the stores that
// received its writes. Given another bucket, the cleanup deletes nothing.
func TestJournalBound(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("bound")
	k := tt.key("k")
	if _, err := tt.put(tt.bucket, k, []byte("x"), nil); err != nil {
		t.Fatal(err)
	}
	e.f.mu.Lock()
	e.f.buckets["other"] = &fakeBucket{objs: map[string][]fakeVersion{}, spelling: map[string]string{}}
	e.f.put(e.f.buckets["other"], k, []byte("not the run's"), 0)
	e.f.mu.Unlock()
	es, err := readJournal(e.jpath)
	if err != nil {
		t.Fatal(err)
	}
	wrong := map[string]*store{"bucket": e.mk("bucket", "other"), "versions": e.stores["versions"]}
	left := cleanup(context.Background(), wrong, es)
	if len(e.f.buckets["other"].objs) == 0 {
		t.Error("the cleanup deleted from a bucket the journal's writes did not go to")
	}
	if len(left) == 0 {
		t.Error("the cleanup reported nothing left on the wrong bucket")
	}
	if left := cleanup(context.Background(), e.stores, es); len(left) > 0 {
		t.Errorf("on the right stores: left %v", left)
	}
}

// TestReceiptIsJournal: a receipt written over the journal would lose
// what the cleanup needs; the run refuses before it writes anything.
func TestReceiptIsJournal(t *testing.T) {
	p := filepath.Join(t.TempDir(), "run.journal")
	o := &options{endpoint: "http://127.0.0.1:1", region: "us-east-1", bucket: "b", prefix: "swath-s3check/", anonymous: true,
		receipt: p, journal: filepath.Join(filepath.Dir(p), ".", "run.journal"), timeout: time.Second}
	var out bytes.Buffer
	if code := o.main(&out, io.Discard); code != 2 {
		t.Errorf("exit %d, want 2", code)
	}
	if strings.Contains(out.String(), "journal "+o.journal) {
		t.Errorf("the run started: %s", out.String())
	}
}

// TestCleanupCommandQuoted: the printed command runs as printed.
func TestCleanupCommandQuoted(t *testing.T) {
	o := &options{endpoint: "http://localhost:9000", region: "us-east-1", bucket: "b", anonymous: true}
	got := o.cleanupCommand("run files/it's.journal")
	for _, want := range []string{"-anonymous", `'run files/it'\''s.journal'`} {
		if !strings.Contains(got, want) {
			t.Errorf("%s: no %s", got, want)
		}
	}
}

// TestSummaryShowsError: a check with findings that then failed shows why
// it could not finish, with -v or without.
func TestSummaryShowsError(t *testing.T) {
	for _, verbose := range []bool{false, true} {
		rc := &receipt{Results: []*result{{ID: "x", Verdict: failed, Severity: stop, Findings: []string{"a finding"}, Error: "the cause: 500"}}}
		var out bytes.Buffer
		rc.summary(&out, verbose)
		if !strings.Contains(out.String(), "the cause: 500") || !strings.Contains(out.String(), "a finding") {
			t.Errorf("verbose=%v:\n%s", verbose, out.String())
		}
	}
}

// TestRenewedKeyRedacted: temporary credentials renewed mid-run sign with
// a new access key id; an answer echoing it is scrubbed too.
func TestRenewedKeyRedacted(t *testing.T) {
	const renewed = "ASIARENEWED000000001"
	e := newEnv(t, quirks{})
	var calls atomic.Int32
	s := e.mk("bucket", "bkt")
	s.creds = aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		if calls.Add(1) == 1 {
			return aws.Credentials{AccessKeyID: canary, SecretAccessKey: "secret"}, nil
		}
		return aws.Credentials{AccessKeyID: renewed, SecretAccessKey: "secret"}, nil
	})
	secrets := secretsOf(canary)
	s.secrets = secrets
	e.r.bucket, e.r.scrub = s, scrubber(secrets, nil)
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodGet { // the fixture is planted; the listing echoes the key id
			return false
		}
		_, id, _ := strings.Cut(r.Header.Get("Authorization"), "Credential=")
		id, _, _ = strings.Cut(id, "/")
		w.WriteHeader(403)
		fmt.Fprintf(w, "<Error><Code>InvalidAccessKeyId</Code><Message>The key %s is not valid</Message></Error>", id)
		return true
	})
	res := e.check(t, "order-prefix-key")
	if b := fmt.Sprint(res); strings.Contains(b, renewed) {
		t.Errorf("the renewed key id reached the result: %s", b)
	}
	if calls.Load() < 2 {
		t.Fatalf("credentials retrieved %d times", calls.Load())
	}
}

// TestCharsetProbesFail: the probes of what AWS refuses (NUL, 1,025
// bytes) answered 500 are no evidence: an error, not a difference.
func TestCharsetProbesFail(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut && strings.Contains(key, "c00\x00") {
			xmlError(w, 500, "InternalError")
			return true
		}
		return false
	})
	if res := e.check(t, "key-charset"); res.Verdict != failed {
		t.Errorf("key-charset with the NUL probe answered 500: %s %v %s", res.Verdict, res.Findings, res.Error)
	}
}

// TestNFDGetFails: a GET answered 500 says nothing about spellings.
func TestNFDGetFails(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodGet && strings.Contains(key, "pair-caf") {
			xmlError(w, 500, "InternalError")
			return true
		}
		return false
	})
	if res := e.check(t, "nfd-nfc-distinct"); res.Verdict != failed {
		t.Errorf("nfd-nfc-distinct with GETs answered 500: %s %v %s", res.Verdict, res.Findings, res.Error)
	}
}

// TestLongKeyBoundsAfterStop: a start-after listing that stops early is a
// finding, and the token listing is still checked.
func TestLongKeyBoundsAfterStop(t *testing.T) {
	e := newEnv(t, quirks{})
	var tokenWalks atomic.Int32
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		q := r.URL.Query()
		if key != "" || q.Get("list-type") != "2" || !strings.Contains(q.Get("prefix"), "/long-key-bounds/") {
			return false
		}
		if q.Get("start-after") != "" {
			fmt.Fprint(w, "<ListBucketResult><IsTruncated>true</IsTruncated></ListBucketResult>")
			return true
		}
		if q.Get("max-keys") == "1" {
			tokenWalks.Add(1)
		}
		return false
	})
	res := e.check(t, "long-key-bounds")
	if res.Verdict != deviates || tokenWalks.Load() == 0 {
		t.Errorf("long-key-bounds: %s %v %s; %d token listings", res.Verdict, res.Findings, res.Error, tokenWalks.Load())
	}
}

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

// TestInvalidPrefixDenied: refused credentials (every listing answers 403
// AccessDenied) are not the refusal AWS gives a signed invalid-UTF-8
// prefix; the check cannot be judged.
func TestInvalidPrefixDenied(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if key == "" && r.URL.Query().Get("list-type") == "2" {
			xmlError(w, 403, "AccessDenied")
			return true
		}
		return false
	})
	if res := e.check(t, "prefix-invalid-utf8"); res.Verdict != failed {
		t.Errorf("prefix-invalid-utf8 answered AccessDenied: %s %v %s", res.Verdict, res.Findings, res.Error)
	}
}

// TestFakeAbortChecksKey: the fake aborts an upload only at its own bucket
// and key, so a cleanup test cannot pass on a wrong target.
func TestFakeAbortChecksKey(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("abort")
	k := tt.key("k")
	resp, err := tt.send(tt.bucket, &request{Method: http.MethodPost, Key: k, Query: [][2]string{{"uploads", ""}}})
	if err != nil {
		t.Fatal(err)
	}
	id := uploadID(resp.Body)
	for _, s := range []*store{tt.bucket, tt.vers} {
		key := k + "-other"
		if s == tt.vers {
			key = k
		}
		resp, err := tt.send(s, &request{Method: http.MethodDelete, Key: key, Query: [][2]string{{"uploadId", id}}})
		if err != nil || resp.Status != 404 {
			t.Errorf("abort at %s %q: %v %v, want 404", s.bucket, key, resp, err)
		}
	}
	if len(e.left()) != 1 {
		t.Errorf("the upload was aborted from the wrong target: %v", e.left())
	}
}
