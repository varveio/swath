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
	"sync"
	"testing"
	"time"
	"unicode/utf8"

	"github.com/aws/aws-sdk-go-v2/aws"
)

// TestRecoveryMangledVersionKey: a store that lists a key holding a C0
// control with U+FFFD in its place (versitygw, 2026-11-29). Recovery of a
// lost PUT lists the key's versions and finds none named exactly; the
// version is still there, under the real key. The cleanup must not call it
// clean.
func TestRecoveryMangledVersionKey(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("lost")
	e.lostPut(t, tt, tt.vers, tt.key("x\x01"))
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if key != "" || !r.URL.Query().Has("versions") {
			return false
		}
		name, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		rec := httptest.NewRecorder()
		e.f.handle(rec, r, name, key)
		w.WriteHeader(rec.Code)
		w.Write(bytes.ReplaceAll(rec.Body.Bytes(), []byte("%01"), []byte("%EF%BF%BD")))
		return true
	})
	left := e.cleanup(t)
	e.assertHonest(t, left)
	if len(left) == 0 {
		t.Error("a versions listing that renames the key: the cleanup reported it clean")
	}
}

// TestCleanupDeleteError200: a DELETE answered 200 with an <Error> body has
// deleted nothing. The cleanup must name the key, not certify it.
func TestCleanupDeleteError200(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("err")
	if _, err := tt.plantKeys("k"); err != nil {
		t.Fatal(err)
	}
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodDelete {
			return false
		}
		w.WriteHeader(200)
		w.Write([]byte("<Error><Code>InternalError</Code></Error>"))
		return true
	})
	left := e.cleanup(t)
	e.assertHonest(t, left)
}

// TestCleanupFolderKey: a filesystem-backed store (versitygw) refuses to
// delete a key while keys under it as a folder remain: 400
// ErrDirectoryNotEmpty. The cleanup deletes the folder key last, or again
// once the keys under it are gone.
func TestCleanupFolderKey(t *testing.T) {
	e := newEnv(t, quirks{})
	tt := e.writer("dir")
	if _, err := tt.plantKeys("a", "a/b"); err != nil {
		t.Fatal(err)
	}
	parent, child := tt.key("a"), tt.key("a/b")
	refused := make(chan struct{})
	var once sync.Once
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodDelete {
			return false
		}
		if key == child { // the child goes only after the parent was refused
			e.f.mu.Unlock()
			<-refused
			e.f.mu.Lock()
			return false
		}
		if key == parent && len(e.f.buckets["bkt"].objs[e.f.id(child)]) > 0 {
			xmlError(w, 400, "ErrDirectoryNotEmpty")
			once.Do(func() { close(refused) })
			return true
		}
		return false
	})
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestJournalBoundAddressing: a journal written with path-style requests
// is not cleaned through virtual-host ones: the identity names the route.
func TestJournalBoundAddressing(t *testing.T) {
	e := newEnv(t, quirks{})
	if _, err := e.writer("addr").plantKeys("k"); err != nil {
		t.Fatal(err)
	}
	es, err := readJournal(e.jpath)
	if err != nil {
		t.Fatal(err)
	}
	moved := map[string]*store{}
	for name, s := range e.stores {
		c := *s
		c.virtualHost = true
		moved[name] = &c
	}
	if err := bound(moved, es); err == nil {
		t.Error("a path-style journal was accepted for virtual-host requests")
	}
}

// TestPreflightHiddenEntries: the ordinary bucket's run prefix holds no
// live object but a version behind a delete marker, or an open upload. A
// lost write's recovery deletes every version of its key and aborts its
// key's uploads, so the preflight must refuse a prefix that holds any.
func TestPreflightHiddenEntries(t *testing.T) {
	t.Run("version behind a marker", func(t *testing.T) {
		e := newEnv(t, quirks{})
		e.f.mu.Lock()
		b := e.f.buckets["bkt"]
		b.versioned = true
		e.f.put(b, e.r.root+"old", []byte("old"), 0)
		e.f.mu.Unlock()
		req := httptest.NewRequest(http.MethodDelete, "/bkt/"+e.r.root+"old", nil)
		e.f.mu.Lock()
		e.f.handle(httptest.NewRecorder(), req, "bkt", e.r.root+"old")
		e.f.mu.Unlock()
		if err := e.r.preflight(context.Background()); err == nil {
			t.Error("the preflight passed a run prefix holding a hidden version")
		}
	})
	t.Run("open upload", func(t *testing.T) {
		e := newEnv(t, quirks{})
		e.f.mu.Lock()
		e.f.uploads["99"] = &fakeUpload{bucket: "bkt", key: e.r.root + "up", parts: map[int][]byte{}}
		e.f.mu.Unlock()
		if err := e.r.preflight(context.Background()); err == nil {
			t.Error("the preflight passed a run prefix holding an open upload")
		}
	})
}

// TestRecordScrubsRequest: what the store sent comes back in later
// requests (a continuation token, a marker) and in its request id; the
// receipt's query, key and request id are scrubbed as its body is.
func TestRecordScrubsRequest(t *testing.T) {
	scrub := scrubber(secretsOf(canary), nil)
	r := &request{Method: http.MethodGet, Key: "k" + canary, Query: [][2]string{{"continuation-token", "t" + canary + "+/="}}}
	resp := &response{Status: 200, Header: http.Header{"X-Amz-Request-Id": {"id-" + canary}}}
	e := record(r, resp, nil, scrub)
	if b := fmt.Sprintf("%+v", e); strings.Contains(b, canary) {
		t.Errorf("the key id reached the receipt: %s", b)
	}
}

// TestFinishScrubsRefused: the refused keys quote the store's answer,
// which may echo the caller; they are scrubbed with the findings.
func TestFinishScrubsRefused(t *testing.T) {
	r := &runner{scrub: scrubber(secretsOf(canary), nil)}
	res := &result{Refused: []string{"k: 400 " + canary}, Findings: []string{canary}, Error: canary}
	r.finish(res)
	if b := fmt.Sprintf("%+v", res); strings.Contains(b, canary) {
		t.Errorf("the key id reached the result: %s", b)
	}
}

// TestSessionTokenRedacted: temporary credentials sign with a session
// token, which the store may echo; it is scrubbed like the key id.
func TestSessionTokenRedacted(t *testing.T) {
	const token = "IQoJb3JpZ2luX2VjEXAMPLESESSIONTOKEN0123456789"
	e := newEnv(t, quirks{})
	s := e.mk("bucket", "bkt")
	s.creds = aws.CredentialsProviderFunc(func(context.Context) (aws.Credentials, error) {
		return aws.Credentials{AccessKeyID: canary, SecretAccessKey: "secret", SessionToken: token}, nil
	})
	secrets := secretsOf()
	s.secrets = secrets
	if _, err := s.send(context.Background(), &request{Method: http.MethodGet, Query: [][2]string{{"list-type", "2"}}}); err != nil {
		t.Fatal(err)
	}
	if got := scrubber(secrets, nil).text("echo " + token); strings.Contains(got, token) {
		t.Errorf("the session token survives the scrubber: %s", got)
	}
}

// TestEndpointUserinfoRefused: credentials in the endpoint URL would be
// printed in the commands the tool suggests; such an endpoint is refused.
func TestEndpointUserinfoRefused(t *testing.T) {
	o := &options{endpoint: "https://user:pass@example.com", region: "us-east-1", bucket: "b", anonymous: true}
	if _, _, err := o.stores(context.Background()); err == nil {
		t.Error("an endpoint with userinfo was accepted")
	}
}

// TestReceiptPrivate: a receipt is the store's answers, which may hold
// what the scrubber misses: it is readable by its owner only.
func TestReceiptPrivate(t *testing.T) {
	p := filepath.Join(t.TempDir(), "r.json")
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
	if got := exit(res, nil, false); got != 2 {
		t.Errorf("exit %d, want 2: the check did not finish", got)
	}
}

// TestUnXML: what XML 1.0 cannot carry, raw or as a character reference,
// and the element holding it; what it allows is not flagged.
func TestUnXML(t *testing.T) {
	for _, c := range []struct {
		body string
		elem string
		bad  bool
	}{
		{"<A><Key>x\x01</Key></A>", "Key", true},
		{"<A><NextContinuationToken>c&#x01;/x</NextContinuationToken></A>", "NextContinuationToken", true},
		{"<A><Prefix>\xc3</Prefix></A>", "Prefix", true},
		{"<A><K>&#16;</K></A>", "K", true},
		{"<A><K>&#31;</K></A>", "K", true},
		{"<A><K>&#9;&#10;&#13;&#x9;&#xA;&#xD;&#32;&#x20;</K></A>", "", false},
		{"<A><K>tab\there</K></A>", "", false},
	} {
		elem, bad := unXML([]byte(c.body))
		if bad != c.bad || elem != c.elem {
			t.Errorf("%q: got %q %v, want %q %v", c.body, elem, bad, c.elem, c.bad)
		}
	}
}

// conditionalFault is a store that answers a conditional PUT with one
// status and does another thing: it writes and answers 412, answers 200
// and does not store, or answers 404 for a missing key and creates it.
func conditionalFault(e *env, kind string) func(w http.ResponseWriter, r *http.Request, key string) bool {
	return func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodPut {
			return false
		}
		inm, im := r.Header.Get("If-None-Match"), r.Header.Get("If-Match")
		name, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		b := e.f.buckets[name]
		exists := len(b.objs[e.f.id(key)]) > 0
		plain := r.Clone(r.Context())
		plain.Header.Del("If-None-Match")
		plain.Header.Del("If-Match")
		switch {
		case kind == "412-but-writes" && inm == "*" && exists:
			e.f.handle(httptest.NewRecorder(), plain, name, key)
			xmlError(w, 412, "PreconditionFailed")
			return true
		case kind == "200-not-stored" && im != "" && exists && !strings.HasPrefix(im, `"0000`):
			w.Header().Set("ETag", `"ffffffffffffffffffffffffffffffff"`)
			w.WriteHeader(200)
			return true
		case kind == "404-but-creates" && im != "" && !exists:
			e.f.handle(httptest.NewRecorder(), plain, name, key)
			xmlError(w, 404, "NoSuchKey")
			return true
		}
		return false
	}
}

// TestConditionalPutReadBack: conditional-put judges what the store did,
// read back, not only the status it answered; a key it created while
// answering 404 is cleaned up.
func TestConditionalPutReadBack(t *testing.T) {
	for _, kind := range []string{"412-but-writes", "200-not-stored", "404-but-creates"} {
		t.Run(kind, func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.setAnswer(conditionalFault(e, kind))
			res := e.check(t, "conditional-put")
			if res.Verdict != deviates || res.Severity != silent {
				t.Errorf("got %s %s %v, want deviates silent", res.Verdict, res.Severity, res.Findings)
			}
			e.f.setAnswer(nil)
			e.assertNothingLeft(t, e.cleanup(t))
		})
	}
}

// TestKeyCharsetCarriesOn: a store that fails one probe key with a 5xx
// (SeaweedFS: 503 for a 1,024-byte key; versitygw: 500 for NUL) does not
// end key-charset: the other probes are judged, and the failed ones are
// named as not judged.
func TestKeyCharsetCarriesOn(t *testing.T) {
	defer func(p time.Duration) { patience = p }(patience)
	patience = 10 * time.Millisecond
	e := newEnv(t, quirks{r2Dots: true})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		switch {
		case r.Method == http.MethodPut && len(key) >= 1024:
			xmlError(w, 503, "ServiceUnavailable")
			return true
		case r.Method == http.MethodPut && strings.ContainsRune(key, 0):
			xmlError(w, 500, "InternalError")
			return true
		}
		return false
	})
	res := e.check(t, "key-charset")
	if res.Verdict != differs || !strings.Contains(strings.Join(res.Findings, " "), "a . segment") {
		t.Errorf("got %s %v: the other probes were not judged", res.Verdict, res.Findings)
	}
	if !strings.Contains(res.Error, "1,024 bytes") || !strings.Contains(res.Error, "NUL") {
		t.Errorf("error %q does not name the probes it could not judge", res.Error)
	}
	e.f.setAnswer(nil)
	e.assertNothingLeft(t, e.cleanup(t))
}

// renameVersionKeys answers versions listings with each C0 control 0x01
// in a key as U+FFFD (versitygw, 2026-11-29).
func renameVersionKeys(e *env) func(w http.ResponseWriter, r *http.Request, key string) bool {
	return func(w http.ResponseWriter, r *http.Request, key string) bool {
		if key != "" || !r.URL.Query().Has("versions") {
			return false
		}
		name, _, _ := strings.Cut(strings.TrimPrefix(r.URL.Path, "/"), "/")
		rec := httptest.NewRecorder()
		e.f.handle(rec, r, name, key)
		w.WriteHeader(rec.Code)
		w.Write(bytes.ReplaceAll(rec.Body.Bytes(), []byte("%01"), []byte("%EF%BF%BD")))
		return true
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

// TestInvalidPrefixRefusedAsDenied: Garage refuses a signed invalid-UTF-8
// prefix with 403 AccessDenied ("Invalid signature"), where AWS answers
// 403 SignatureDoesNotMatch. When the same credentials list a valid prefix,
// the 403 is the prefix's: a refusal, as on AWS. When they cannot, it is
// not judged.
func TestInvalidPrefixRefusedAsDenied(t *testing.T) {
	for _, control := range []bool{true, false} {
		e := newEnv(t, quirks{})
		e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
			p := r.URL.Query().Get("prefix")
			if key == "" && r.URL.Query().Get("list-type") == "2" && (!utf8.ValidString(p) || !control && strings.HasSuffix(p, "/f")) {
				xmlError(w, 403, "AccessDenied")
				return true
			}
			return false
		})
		res := e.check(t, "prefix-invalid-utf8")
		want := map[bool]verdict{true: conforms, false: failed}[control]
		if res.Verdict != want {
			t.Errorf("control listing allowed=%v: got %s %q, want %s", control, res.Verdict, res.Error, want)
		}
		e.f.setAnswer(nil)
		e.cleanup(t)
	}
}

// TestOverwriteEndsUpload: Garage drops an open multipart upload when a
// plain PUT replaces its key, so the next part answers 404 NoSuchUpload.
// That is unlike AWS, which keeps the upload: differs, not an error.
func TestOverwriteEndsUpload(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut && r.URL.Query().Has("uploadId") {
			delete(e.f.uploads, r.URL.Query().Get("uploadId"))
			xmlError(w, 404, "NoSuchUpload")
			return true
		}
		return false
	})
	res := e.check(t, "overwrite-order")
	if res.Verdict != differs || !strings.Contains(strings.Join(res.Findings, " "), "NoSuchUpload") {
		t.Errorf("got %s %v %q, want differs naming NoSuchUpload", res.Verdict, res.Findings, res.Error)
	}
	e.f.setAnswer(nil)
	e.assertNothingLeft(t, e.cleanup(t))
}
