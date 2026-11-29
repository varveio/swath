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
	"unicode/utf8"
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
			if res := e.check(t, "prefix-invalid-utf8"); res.Verdict == conforms {
				t.Errorf("a throttled probe was judged conforming")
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
