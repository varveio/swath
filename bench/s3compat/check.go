// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"slices"
	"strconv"
	"strings"
)

// basis is why S3 is held to a check's rule.
type basis string

const (
	documented  basis = "documented"  // AWS's documentation states it
	established basis = "established" // AWS does it, without promising it; a difference is "differs"
	capability  basis = "capability"  // what the store accepts; a difference is "differs"
)

// verdict is what a check found.
type verdict string

const (
	conforms verdict = "conforms" // the store answered as S3 does
	deviates verdict = "deviates" // it broke a documented rule (see the findings)
	differs  verdict = "differs"  // it differs from what AWS does, where AWS promises nothing
	skipped  verdict = "skipped"  // the check needs what the run was not given
	failed   verdict = "error"    // the check could not be judged
)

// severity is what a deviation costs a client that follows S3's rules.
type severity string

const (
	silent severity = "silent" // wrong output it cannot detect: keys missing, extra or wrong
	stop   severity = "stop"   // an answer it can detect and stop on
	minor  severity = "minor"  // different, harmless to a listing
)

// check is one assertion about the store, on a fixture of its own under
// its own prefix.
type check struct {
	id       string
	rule     string // what S3 does, in a sentence
	basis    basis
	seen     string // where it has been seen to deviate or differ
	versions bool   // needs the versioned bucket
	writes   bool   // writes beyond planting its fixture, or needs bodies: not in a read-only run
	costly   bool   // hundreds of PUTs: only with -costly
	run      func(t *T) error
}

// result is a check's outcome, as the receipt records it.
type result struct {
	ID        string     `json:"id"`
	Rule      string     `json:"rule"`
	Basis     basis      `json:"basis"`
	Verdict   verdict    `json:"verdict"`
	Severity  severity   `json:"severity,omitempty"`
	Findings  []string   `json:"findings,omitempty"`
	Refused   []string   `json:"refused,omitempty"` // fixture keys the store refused, with its answer
	Error     string     `json:"error,omitempty"`
	Puts      int        `json:"puts"`
	Requests  int        `json:"requests"`
	Exchanges []exchange `json:"exchanges,omitempty"`
}

// T is one check's run: its prefix, its stores, what it sent and found.
type T struct {
	ctx    context.Context
	bucket *store // the listing bucket
	vers   *store // the versioned bucket, or nil
	prefix string // the check's prefix, under the run's
	res    *result
	j      *journal
	scrub  func(exchange) exchange
	// planted, if set, means the store already holds every fixture
	// (-read-only): plant writes nothing and calls planted with the keys,
	// which may end the check with errPlanted (-fixture).
	planted func(keys []string) error
}

// errPlanted ends a check once its fixture is known (-fixture).
var errPlanted = errors.New("fixture recorded")

// deviate records a finding against a documented rule. The worst severity
// is the check's.
func (t *T) deviate(sev severity, format string, args ...any) {
	t.res.Verdict = deviates
	if rank(sev) > rank(t.res.Severity) {
		t.res.Severity = sev
	}
	t.res.Findings = append(t.res.Findings, fmt.Sprintf(format, args...))
}

// differ records a difference from what AWS does where it promises
// nothing; it never outranks a deviation.
func (t *T) differ(format string, args ...any) {
	if t.res.Verdict != deviates {
		t.res.Verdict = differs
	}
	t.res.Findings = append(t.res.Findings, fmt.Sprintf(format, args...))
}

func rank(s severity) int { return slices.Index([]severity{"", minor, stop, silent}, s) }

// key is name under the check's prefix.
func (t *T) key(name string) string { return t.prefix + name }

// rel is key relative to the check's prefix, for findings.
func (t *T) rel(key string) string { return strings.TrimPrefix(key, t.prefix) }

// send sends r to s once, recording the exchange.
func (t *T) send(s *store, r *request) (*response, error) {
	t.res.Requests++
	resp, err := s.send(t.ctx, r)
	t.res.Exchanges = append(t.res.Exchanges, t.scrub(record(r, resp, err)))
	return resp, err
}

// write sends a request that writes: journaled before it is sent, and
// the version it creates journaled after.
func (t *T) write(s *store, op string, r *request) (*response, error) {
	if err := t.j.add(entry{Store: s.name, Op: op, Key: r.Key}); err != nil {
		return nil, err
	}
	if op == "put" {
		t.res.Puts++
	}
	resp, err := t.send(s, r)
	if err != nil {
		return nil, err
	}
	if op == "put" && resp.Status/100 == 4 {
		// Refused: nothing was stored, nothing to delete.
		if err := t.j.add(entry{Store: s.name, Op: "refused", Key: r.Key}); err != nil {
			return nil, err
		}
	}
	if v := resp.Header.Get("X-Amz-Version-Id"); v != "" && v != "null" && resp.Status/100 == 2 {
		if err := t.j.add(entry{Store: s.name, Op: "version", Key: r.Key, VersionID: v}); err != nil {
			return nil, err
		}
	}
	return resp, nil
}

// put writes an object at key (absolute) on s.
func (t *T) put(s *store, key string, body []byte, h http.Header) (*response, error) {
	return t.write(s, "put", &request{Method: http.MethodPut, Key: key, Body: body, Header: h})
}

// del deletes key on s (a delete marker on a versioned bucket).
func (t *T) del(s *store, key string) (*response, error) {
	return t.write(s, "delete", &request{Method: http.MethodDelete, Key: key})
}

// get reads key on s.
func (t *T) get(s *store, key string) (*response, error) {
	return t.send(s, &request{Method: http.MethodGet, Key: key})
}

// listQuery is one ListObjectsV2 request.
type listQuery struct {
	Prefix, Delimiter, StartAfter, Token string
	MaxKeys                              int // 0: the store's default
}

func (q listQuery) params() [][2]string {
	p := [][2]string{{"list-type", "2"}, {"encoding-type", "url"}}
	for _, kv := range [][2]string{{"prefix", q.Prefix}, {"delimiter", q.Delimiter}, {"start-after", q.StartAfter}, {"continuation-token", q.Token}} {
		if kv[1] != "" {
			p = append(p, kv)
		}
	}
	if q.MaxKeys > 0 {
		p = append(p, [2]string{"max-keys", strconv.Itoa(q.MaxKeys)})
	}
	return p
}

// statusError is an answer that is not a success.
type statusError struct {
	Status int
	Code   string
}

func (e *statusError) Error() string { return fmt.Sprintf("%d %s", e.Status, e.Code) }

// errTimeout is a request the store did not answer in time: a finding (a
// listing that hangs), not a failure of the check.
var errTimeout = errors.New("no answer in time")

func timeout(err error) error {
	var ne net.Error
	if errors.As(err, &ne) && ne.Timeout() {
		return fmt.Errorf("%w: %v", errTimeout, err)
	}
	return err
}

// list sends one ListObjectsV2 request to the listing bucket. A
// start-after outside the bound rule is a bug in the check: AWS refuses
// it, so its answer would prove nothing.
func (t *T) list(q listQuery) (*listPage, error) {
	if !safeBound(q.StartAfter) {
		return nil, fmt.Errorf("the check sends start-after %q, which S3 refuses as a bound", q.StartAfter)
	}
	resp, err := t.send(t.bucket, &request{Method: http.MethodGet, Query: q.params()})
	if err != nil {
		return nil, timeout(err)
	}
	if resp.Status != http.StatusOK {
		return nil, &statusError{resp.Status, errorCode(resp.Body)}
	}
	return parseList(resp.Body)
}

// pageLimit bounds every walk: a store that never ends a listing is a
// finding, not a hang of the tool.
const pageLimit = 5000

// walk lists q to its end by continuation tokens and returns every entry
// (keys and common prefixes, in the order sent, page by page) and the
// pages. A truncated page without a token, or a token the walk already
// followed, ends it with a finding.
func (t *T) walk(q listQuery) ([]string, []*listPage, error) {
	var got []string
	var pages []*listPage
	seen := map[string]bool{}
	for len(pages) < pageLimit {
		p, err := t.list(q)
		if err != nil {
			return got, pages, err
		}
		pages = append(pages, p)
		got = append(got, merge(p.Keys, p.Prefixes)...)
		if !p.Truncated {
			return got, pages, nil
		}
		switch {
		case p.Token == "":
			t.deviate(stop, "page %d is truncated with no continuation token", len(pages))
			return got, pages, nil
		case seen[p.Token]:
			t.deviate(stop, "page %d returns a continuation token already followed", len(pages))
			return got, pages, nil
		}
		seen[p.Token] = true
		q.Token, q.StartAfter = p.Token, ""
	}
	t.deviate(stop, "the listing did not end within %d pages", pageLimit)
	return got, pages, nil
}

// merge is a page's keys and common prefixes as one sequence: S3 sends
// them as two lists, each in byte order, so they are merged by bytes, and
// a list out of order stays out of order.
func merge(keys, prefixes []string) []string {
	out := make([]string, 0, len(keys)+len(prefixes))
	i, j := 0, 0
	for i < len(keys) && j < len(prefixes) {
		if keys[i] < prefixes[j] {
			out, i = append(out, keys[i]), i+1
		} else {
			out, j = append(out, prefixes[j]), j+1
		}
	}
	return append(append(out, keys[i:]...), prefixes[j:]...)
}

// versionsQuery is one ListObjectVersions request.
type versionsQuery struct {
	Prefix, KeyMarker, VersionIDMarker string
	MaxKeys                            int
}

// listVersions sends one ListObjectVersions request to the versioned
// bucket.
func (t *T) listVersions(q versionsQuery) (*versionsPage, error) {
	p := [][2]string{{"versions", ""}, {"encoding-type", "url"}, {"prefix", q.Prefix}}
	if q.KeyMarker != "" {
		p = append(p, [2]string{"key-marker", q.KeyMarker})
		if q.VersionIDMarker != "" {
			p = append(p, [2]string{"version-id-marker", q.VersionIDMarker})
		}
	}
	if q.MaxKeys > 0 {
		p = append(p, [2]string{"max-keys", strconv.Itoa(q.MaxKeys)})
	}
	resp, err := t.send(t.vers, &request{Method: http.MethodGet, Query: p})
	if err != nil {
		return nil, timeout(err)
	}
	if resp.Status != http.StatusOK {
		return nil, &statusError{resp.Status, errorCode(resp.Body)}
	}
	return parseVersions(resp.Body)
}

// quote is keys as %q, comma-separated, for findings.
func quote(keys ...string) string {
	q := make([]string, len(keys))
	for i, k := range keys {
		q[i] = strconv.Quote(k)
	}
	return strings.Join(q, ", ")
}
