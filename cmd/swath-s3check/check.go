// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net"
	"net/http"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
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
	planted  verdict = "planted"  // -plant-only: its fixture is in the store, not yet judged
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
	Seen      string     `json:"seen,omitempty"` // where it has deviated or differed before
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
	ctx     context.Context
	bucket  *store // the listing bucket
	vers    *store // the versioned bucket, or nil
	prefix  string // the check's prefix, under the run's
	res     *result
	j       *journal
	scrub   redactor
	phase   phase
	stored  map[string]bool // readOnly: what the store holds (nil: every fixture key)
	collect func(keys ...string)
	// probing: a check that measures which keys a store takes (key-charset).
	// An optional key whose write fails for another reason (a server error,
	// throttling that does not end, a lost answer) is put in unjudged and the
	// check goes on, instead of ending.
	probing  bool
	unjudged map[string]string // key -> why
}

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
	t.res.Exchanges = append(t.res.Exchanges, record(r, resp, err, t.scrub))
	return resp, err
}

// write sends a request that writes: its intent journaled before it is
// sent, and its outcome after (acked, with the version it made; refused,
// when the store answered that nothing was made). A write whose answer is
// lost, or a server error, leaves the intent alone: the cleanup recovers
// it. A 200 whose body is an S3 error (CompleteMultipartUpload may answer
// so) made nothing.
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
	outcome := entry{Store: s.name, Key: r.Key}
	switch {
	case acked(resp):
		outcome.Op, outcome.VersionID = "acked", resp.Header.Get("X-Amz-Version-Id")
	case resp.Status/100 == 2, resp.Status/100 == 4:
		outcome.Op = "refused"
	default:
		return resp, nil
	}
	return resp, t.j.add(outcome)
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
		return fmt.Errorf("%w: %w", errTimeout, err)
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
	p, err := parseList(resp.Body)
	if err != nil {
		return nil, t.notXML("ListObjectsV2", resp.Body, err)
	}
	t.shape(q, p)
	return p, nil
}

// shape checks what a page holds against what was asked: no key outside
// the prefix; with a delimiter, no key holding it past the prefix (it
// belongs in a common prefix), and each common prefix the prefix, more
// bytes, then the delimiter.
func (t *T) shape(q listQuery, p *listPage) {
	if !utf8.ValidString(q.Prefix) {
		return // how such a prefix is read is not promised (prefix-invalid-utf8 asks)
	}
	for _, k := range p.Keys {
		switch {
		case !strings.HasPrefix(k, q.Prefix):
			t.deviate(silent, "prefix %s returns %s, outside it", quote(t.rel(q.Prefix)), quote(t.rel(k)))
		case q.Delimiter != "" && strings.Contains(k[len(q.Prefix):], q.Delimiter):
			t.deviate(stop, "delimiter %s: key %s is returned whole, not rolled up into a common prefix", quote(q.Delimiter), quote(t.rel(k)))
		}
	}
	for _, cp := range p.Prefixes {
		rest, ok := strings.CutPrefix(cp, q.Prefix)
		if q.Delimiter == "" || !ok || rest == "" || !strings.HasSuffix(rest, q.Delimiter) || strings.Index(rest, q.Delimiter) != len(rest)-len(q.Delimiter) {
			t.deviate(stop, "prefix %s, delimiter %s: common prefix %s is not the prefix, more bytes and the delimiter", quote(t.rel(q.Prefix)), quote(q.Delimiter), quote(t.rel(cp)))
		}
	}
}

// pageLimit bounds every walk: a store that never ends a listing is a
// finding, not a hang of the tool.
const pageLimit = 5000

// maxWalkBytes bounds the entry bytes a walk holds. The checks' fixtures
// list in well under a megabyte; a store that ignores the prefix and sends
// fresh tokens forever would otherwise fill memory before pageLimit.
const maxWalkBytes = 32 << 20

// walk lists q to its end by continuation tokens and returns every entry
// (keys and common prefixes, in the order sent, page by page) and the
// pages. A truncated page without a token, a final page with one, a
// token the walk already followed, or more than maxWalkBytes of entries
// ends it with a finding and errStopped.
func (t *T) walk(q listQuery) ([]string, []*listPage, error) {
	var got []string
	var pages []*listPage
	seen := map[string]bool{}
	bound := q.StartAfter
	held := 0
	for len(pages) < pageLimit {
		p, err := t.list(q)
		if err != nil {
			return got, pages, err
		}
		pages = append(pages, p)
		got = append(got, t.after(bound, merge(p.Keys, p.Prefixes))...)
		for _, e := range merge(p.Keys, p.Prefixes) {
			held += len(e)
		}
		switch {
		case !p.Truncated && p.Token != "":
			t.deviate(stop, "page %d is final (IsTruncated false) but holds a continuation token", len(pages))
			return got, pages, errStopped
		case !p.Truncated:
			return got, pages, nil
		case held > maxWalkBytes:
			t.deviate(stop, "the listing sent over %d MiB of names in %d pages and was not done (the checks' fixtures are far smaller)", maxWalkBytes>>20, len(pages))
			return got, pages, errStopped
		}
		switch {
		case p.Token == "":
			t.deviate(stop, "page %d is truncated with no continuation token", len(pages))
			return got, pages, errStopped
		case seen[p.Token]:
			t.deviate(stop, "page %d returns a continuation token already followed", len(pages))
			return got, pages, errStopped
		}
		if held += len(p.Token); held > maxWalkBytes { // seen keeps every token followed
			t.deviate(stop, "the listing sent over %d MiB of names and tokens in %d pages and was not done (the checks' fixtures are far smaller)", maxWalkBytes>>20, len(pages))
			return got, pages, errStopped
		}
		seen[p.Token] = true
		q.Token, q.StartAfter = p.Token, ""
	}
	t.deviate(stop, "the listing did not end within %d pages", pageLimit)
	return got, pages, errStopped
}

// after is entries without those at or before bound, each a finding: S3
// lists only what follows start-after (AWS documents it for common
// prefixes too). A client can see such an entry against its own bound, so
// it is a stop, and it is not then counted as an extra.
func (t *T) after(bound string, entries []string) []string {
	if bound == "" {
		return entries
	}
	var out, before []string
	for _, e := range entries {
		if e <= bound {
			before = append(before, t.rel(e))
		} else {
			out = append(out, e)
		}
	}
	if len(before) > 0 {
		t.deviate(stop, "start-after %s returns %s, not after it", quote(t.rel(bound)), clip(before))
	}
	return out
}

// listAll walks q to its end and returns its pages as one: a store may
// end a page before max-keys with a token, so a check that judges a whole
// listing must read every page. A walk that stopped early is errStopped,
// its finding recorded.
func (t *T) listAll(q listQuery) (*listPage, error) {
	_, pages, err := t.walk(q)
	if err != nil {
		return nil, err
	}
	all := &listPage{EncodingType: "url"}
	for _, p := range pages {
		// walk has reported what is not after the bound; it is left out here too
		all.Keys = append(all.Keys, slices.DeleteFunc(slices.Clone(p.Keys), func(k string) bool { return q.StartAfter != "" && k <= q.StartAfter })...)
		all.Prefixes = append(all.Prefixes, slices.DeleteFunc(slices.Clone(p.Prefixes), func(k string) bool { return q.StartAfter != "" && k <= q.StartAfter })...)
		all.Objects = append(all.Objects, p.Objects...)
		if p.EncodingType != "url" {
			all.EncodingType = p.EncodingType
		}
	}
	return all, nil
}

// errStopped is a walk that could not reach the end of its listing: the
// deviation is recorded (stop: a client sees it), and the check ends
// there rather than call the keys it never reached missing.
var errStopped = errors.New("the listing stopped early")

// walkExpect walks q and compares what it lists with want. A walk that
// stopped early has its finding recorded and is not compared (the keys it
// never reached are not missing); the check goes on with its other
// listings.
func (t *T) walkExpect(what string, q listQuery, want []string) error {
	got, _, err := t.walk(q)
	switch {
	case errors.Is(err, errStopped):
		return nil
	case err != nil:
		return err
	}
	t.expect(what, got, want)
	return nil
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
	vp, err := parseVersions(resp.Body)
	if err != nil {
		return nil, t.notXML("ListObjectVersions", resp.Body, err)
	}
	return vp, nil
}

// notXML judges a 200 answer that does not parse. One that holds what XML
// 1.0 cannot carry (a C0 control, raw or as a character reference; bytes
// that are not UTF-8) is the store's: a stop, naming the element, and the
// listing ends there (errStopped). Anything else is an error of the check.
func (t *T) notXML(what string, body []byte, err error) error {
	elem, ok := unXML(body)
	if !ok {
		return err
	}
	t.deviate(stop, "a 200 answer to %s is not XML: <%s> holds what XML 1.0 cannot carry (%v)", what, elem, err)
	return errStopped
}

// cref is a character reference to a character XML 1.0 does not allow.
var cref = regexp.MustCompile(`&#(x0*[0-8bBcCeEfF]|x0*1[0-9a-fA-F]|0*[0-8]|0*1[124-9]|0*2[0-9]|0*3[01]);`)

// unXML finds the first thing in body XML 1.0 cannot carry and the
// element holding it.
func unXML(body []byte) (string, bool) {
	at := -1
	if m := cref.FindIndex(body); m != nil {
		at = m[0]
	}
	for i := 0; i < len(body) && (at < 0 || i < at); {
		r, n := utf8.DecodeRune(body[i:])
		if r == utf8.RuneError && n == 1 || r < 0x20 && r != '\t' && r != '\n' && r != '\r' || r == 0xFFFE || r == 0xFFFF {
			at = i
			break
		}
		i += n
	}
	if at < 0 {
		return "", false
	}
	open := bytes.LastIndexByte(body[:at], '<')
	if open < 0 {
		return "?", true
	}
	name := body[open+1 : at]
	if end := bytes.IndexAny(name, " />"); end >= 0 {
		name = name[:end]
	}
	return string(name), true
}

// quote is keys as %q, comma-separated, for findings.
func quote(keys ...string) string {
	q := make([]string, len(keys))
	for i, k := range keys {
		q[i] = quoteKey(k)
	}
	return strings.Join(q, ", ")
}

// quoteKey is k as %q, a long key cut to its first bytes and its length:
// a finding about a 1,024-byte key should still fit on a line.
func quoteKey(k string) string {
	const keep = 40
	if len(k) <= 2*keep {
		return strconv.Quote(k)
	}
	cut := keep
	for cut > 0 && !utf8.RuneStart(k[cut]) {
		cut--
	}
	return fmt.Sprintf("%s… (%d bytes)", strconv.Quote(k[:cut]), len(k))
}
