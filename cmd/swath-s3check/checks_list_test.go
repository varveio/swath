// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"fmt"
	"maps"
	"net/http"
	"slices"
	"strings"
	"sync/atomic"
	"testing"
	"time"
	"unicode/utf8"

	"golang.org/x/text/unicode/norm"
)

// TestLongKeyBoundsOperational: a 429, SlowDown or refused credentials on
// the 1,024-byte bound is the store asking for less or refusing the
// caller, not a refused bound. It is an error, never a deviation.
func TestLongKeyBoundsOperational(t *testing.T) {
	for _, c := range []struct {
		status int
		code   string
	}{{429, "TooManyRequests"}, {400, "SlowDown"}, {403, "AccessDenied"}, {400, "ExpiredToken"}} {
		t.Run(c.code, func(t *testing.T) {
			e := newEnv(t, quirks{})
			e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
				if r.Method != http.MethodGet || key != "" || !strings.Contains(r.URL.RawQuery, "long-key-bounds") {
					return false
				}
				xmlError(w, c.status, c.code)
				return true
			})
			if res := e.check(t, "long-key-bounds"); res.Verdict == deviates {
				t.Errorf("%d %s judged a deviation: %v", c.status, c.code, res.Findings)
			}
		})
	}
}

// TestKeyCharsetCarriesOn: a store that answers a probe key with a 5xx
// (SeaweedFS 4.55: 503 for a 1,024-byte key; versitygw 1.11: 500 for NUL,
// one of the keys AWS refuses) does not end key-charset, and is not an
// error of the run: the other probes are judged, the failed ones are named
// as not judged, and a store that otherwise deviates (here SeaweedFS's
// folded //) exits 1.
func TestKeyCharsetCarriesOn(t *testing.T) {
	defer func(p time.Duration) { patience = p }(patience)
	patience = 10 * time.Millisecond
	e := newEnv(t, quirks{foldSlashes: true})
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
	f := strings.Join(res.Findings, " | ")
	if res.Verdict != deviates || res.Severity != silent || res.Error != "" {
		t.Errorf("got %s %s %v %q, want deviates silent (the folded //) and no error", res.Verdict, res.Severity, res.Findings, res.Error)
	}
	if !strings.Contains(f, "not judged") || !strings.Contains(f, "1,024 bytes (503") || !strings.Contains(f, "NUL (500") {
		t.Errorf("findings %q do not name the probes it could not judge", f)
	}
	if code := exit([]*result{res}, nil, false); code != 1 {
		t.Errorf("exit %d, want 1", code)
	}
	e.f.setAnswer(nil)
	e.assertNothingLeft(t, e.cleanup(t))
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

// TestInvalidPrefixThrottled: a 429 or SlowDown to the invalid-UTF-8
// prefix is the store asking for less, not a refusal of the prefix. The
// check must not call that conforming.
func TestInvalidPrefixThrottled(t *testing.T) {
	defer func(p time.Duration) { patience = p }(patience)
	patience = 10 * time.Millisecond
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
			if res := e.check(t, "prefix-invalid-utf8"); res.Verdict != failed {
				t.Errorf("a throttled probe: %s %q, want an error", res.Verdict, res.Error)
			}
		})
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

// TestInvalidPrefixServerError: SeaweedFS 4.55 answers the invalid-UTF-8
// prefix 500, however often it is asked. That says nothing of how it reads
// the prefix: the check is skipped as not judged, and is no error of the
// run.
func TestInvalidPrefixServerError(t *testing.T) {
	defer func(p time.Duration) { patience = p }(patience)
	patience = 10 * time.Millisecond
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodGet || key != "" || !strings.Contains(r.URL.RawQuery, "%C3") || strings.Contains(r.URL.RawQuery, "%C3%") {
			return false
		}
		xmlError(w, 500, "InternalError")
		return true
	})
	res := e.check(t, "prefix-invalid-utf8")
	if res.Verdict != skipped || res.Error != "not judged, the store answers the listing with a server error: 500 InternalError" {
		t.Errorf("got %s %q, want skipped, not judged", res.Verdict, res.Error)
	}
}

// TestKeyCharsetProbeThrottled: a probe the store throttles (503 SlowDown)
// however long the checker backs off says nothing about the key: it is an
// error of the run, exit 2, never a probe merely not judged on a check
// that otherwise conforms.
func TestKeyCharsetProbeThrottled(t *testing.T) {
	defer func(p time.Duration) { patience = p }(patience)
	patience = 10 * time.Millisecond
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method == http.MethodPut && len(key) >= 1024 {
			xmlError(w, 503, "SlowDown")
			return true
		}
		return false
	})
	res := e.check(t, "key-charset")
	if res.Verdict != failed || !strings.Contains(res.Error, "SlowDown") {
		t.Errorf("got %s %v %q, want an error naming the throttling", res.Verdict, res.Findings, res.Error)
	}
	if code := exit([]*result{res}, nil, false); code != 2 {
		t.Errorf("exit %d, want 2", code)
	}
	e.f.setAnswer(nil)
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestNFDNFCListingDocumented: nfd-nfc-distinct's basis is established
// (AWS keeps both spellings; it does not promise to), so one key listed
// for both spellings only differs. A listing that is wrong in a way AWS
// documents (here a key sent twice) still deviates.
func TestNFDNFCListingDocumented(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(listAnswer(e, func(_ *http.Request, b []byte) []byte {
		i, j := bytes.Index(b, []byte("<Contents>")), bytes.Index(b, []byte("</Contents>"))
		if i < 0 || j < 0 {
			return b
		}
		end := j + len("</Contents>")
		return slices.Concat(b[:end], b[i:end], b[end:])
	}))
	if res := e.check(t, "nfd-nfc-distinct"); res.Verdict != deviates || res.Severity != stop {
		t.Errorf("a key sent twice: %s %s %v, want deviates stop", res.Verdict, res.Severity, res.Findings)
	}
}

// TestNFDNFCListingHidesOne: a store that keeps both spellings, each GET
// answering its own object, but lists only the NFC one does not fold
// them: its listing leaves out a key it holds, a silent deviation, exit 1.
func TestNFDNFCListingHidesOne(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(listAnswer(e, func(_ *http.Request, b []byte) []byte {
		i, j := bytes.Index(b, []byte("<Contents>")), bytes.Index(b, []byte("</Contents>"))
		if i < 0 || j < 0 {
			return b
		}
		return slices.Concat(b[:i], b[j+len("</Contents>"):]) // the first entry: NFD sorts first
	}))
	res := e.check(t, "nfd-nfc-distinct")
	if f := strings.Join(res.Findings, " | "); res.Verdict != deviates || res.Severity != silent || !strings.Contains(f, "1 missing") || !strings.Contains(f, "pair-café") {
		t.Errorf("the NFD key left out of the listing: %s %s %v, want deviates silent naming it", res.Verdict, res.Severity, res.Findings)
	}
	if code := exit([]*result{res}, nil, false); code != 1 {
		t.Errorf("exit %d, want 1", code)
	}
}

// TestNFDNFCFoldedOnWrite: a store that folds the NFD spelling into the
// NFC one when it is written, and not when it is read (the NFD spelling is
// stored as NFC; GET of the NFD spelling answers 404; the listing holds the
// NFC key alone), keeps one object for both spellings: a fold, which only
// differs (exit 0), as R2's fold on write and read does.
func TestNFDNFCFoldedOnWrite(t *testing.T) {
	e := newEnv(t, quirks{})
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if r.Method != http.MethodPut || !strings.Contains(key, "pair-café") {
			return false
		}
		rec := e.f.serve(r, norm.NFC.String(key))
		maps.Copy(w.Header(), rec.Header())
		w.WriteHeader(rec.Code)
		w.Write(rec.Body.Bytes())
		return true
	})
	res := e.check(t, "nfd-nfc-distinct")
	if f := strings.Join(res.Findings, " | "); res.Verdict != differs || !strings.Contains(f, "one key, \"pair-café\", for both spellings") {
		t.Errorf("got %s %s %q %q, want differs: one key for both spellings", res.Verdict, res.Severity, res.Findings, res.Error)
	}
	if code := exit([]*result{res}, nil, false); code != 0 {
		t.Errorf("exit %d, want 0", code)
	}
	e.f.setAnswer(nil)
	e.assertNothingLeft(t, e.cleanup(t))
}

// TestInvalidPrefixTransient500: one server error to the invalid-UTF-8
// prefix is asked again, as a write would be, and the answer that follows
// is judged: one transient 500 does not leave the check not judged.
func TestInvalidPrefixTransient500(t *testing.T) {
	defer func(p time.Duration) { patience = p }(patience)
	patience = 200 * time.Millisecond // the listing is sent again once
	e := newEnv(t, quirks{})
	failed := false
	e.f.setAnswer(func(w http.ResponseWriter, r *http.Request, key string) bool {
		if failed || r.Method != http.MethodGet || key != "" || !strings.Contains(r.URL.RawQuery, "%C3") || strings.Contains(r.URL.RawQuery, "%C3%") {
			return false
		}
		failed = true
		xmlError(w, 500, "InternalError")
		return true
	})
	if res := e.check(t, "prefix-invalid-utf8"); res.Verdict != conforms || res.Error != "" {
		t.Errorf("got %s %q %q, want conforms (the answer after the 500, as AWS reads the prefix)", res.Verdict, res.Findings, res.Error)
	}
}
