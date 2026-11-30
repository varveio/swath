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
	"unicode/utf8"
)

// basis is why S3 is held to a check's rule.
type basis string

const (
	documented  basis = "documented"  // AWS's documentation states it
	established basis = "established" // AWS does it, without promising it; a difference is "differs"
	capability  basis = "capability"  // what the store accepts; a difference is "differs"
)

// basisText says what each basis holds a store to.
var basisText = map[basis]string{
	documented:  "documented: AWS's S3 documentation states this rule",
	established: "established: AWS S3 does this but does not document it, so a store that does otherwise differs",
	capability:  "capability: what a store accepts; AWS S3 accepts it",
}

// verdict is what a check found.
type verdict string

const (
	conforms verdict = "conforms" // the store answered as S3 does
	deviates verdict = "deviates" // it broke a documented rule (see the findings)
	differs  verdict = "differs"  // it differs from what AWS does, where AWS promises nothing
	skipped  verdict = "skipped"  // the check needs what the run was not given
	planted  verdict = "planted"  // fixture plant: its fixture is in the store, not yet judged
	failed   verdict = "error"    // the check could not be judged
)

// verdicts is every verdict, conforming first: what enumerates verdicts
// (the report's count) ranges over it.
var verdicts = []verdict{conforms, deviates, differs, skipped, planted, failed}

// legend is what the verdicts and severities mean: the one text the
// console summary and the report print, each as it writes a list.
var legend = []struct {
	term, meaning string
	sub           bool // a severity, under deviates
}{
	{term: "conforms", meaning: "the store answered as S3 does"},
	{term: "deviates", meaning: "breaks a rule AWS documents, at a severity:"},
	{term: "silent", meaning: "a client that follows S3's rules gets wrong output and cannot tell", sub: true},
	{term: "stop", meaning: "it gets an answer it can detect and stop on", sub: true},
	{term: "minor", meaning: "harmless to a listing", sub: true},
	{term: "differs", meaning: "unlike AWS S3, where AWS promises nothing"},
	{term: "skipped", meaning: "no verdict, and why: the run lacks what the check needs, the store refuses fixture keys it needs, or the store's answers say nothing either way (not judged)"},
	{term: "planted", meaning: "`fixture plant` wrote its fixture; `fixture judge` judges it"},
	{term: "not judged", meaning: "a request the store answered with a server error while it answered the check's others, so nothing is judged from it"},
	{term: "error", meaning: "the check could not finish (throttling or refused credentials that did not end, a lost answer), which says nothing of the store"},
}

// severity is what a deviation costs a client that follows S3's rules;
// a finding's severity may also be difference or remark.
type severity string

const (
	silent severity = "silent" // wrong output it cannot detect: keys missing, extra or wrong
	stop   severity = "stop"   // an answer it can detect and stop on
	minor  severity = "minor"  // different, harmless to a listing

	difference severity = "differs" // a finding of a difference from what AWS does, where it promises nothing
	remark     severity = "note"    // what a check could not judge; no verdict of its own
)

// kindOf is how a finding of sev reads: its verdict, and a deviation's
// severity.
func kindOf(sev severity) string {
	switch sev {
	case difference:
		return "differs"
	case remark:
		return "not judged"
	}
	return "deviates " + string(sev)
}

// group is a family of checks, which --only and --skip can name.
type group string

const (
	keysGroup       group = "keys"        // which keys a store takes, and whether it keeps them apart
	orderGroup      group = "order"       // the order of a listing
	prefixGroup     group = "prefix"      // what a prefix matches
	startAfterGroup group = "start-after" // listing from a bound
	delimiterGroup  group = "delimiter"   // common prefixes
	pagesGroup      group = "pages"       // what a page holds, its tokens and encoding
	versionsGroup   group = "versions"    // ListObjectVersions
	writesGroup     group = "writes"      // conditional writes
)

// rule is a rule of S3's that a finding breaks: what S3 does, the AWS page
// that states it, and what a client that follows it experiences, by the
// severity of the finding.
type rule struct {
	text   string
	doc    string
	impact map[severity]string
}

// check is one assertion about the store, on a fixture of its own under
// its own prefix.
type check struct {
	id       string
	group    group
	rule     string // what S3 does, in a sentence
	basis    basis
	doc      string // documented: the AWS page that states the rule
	versions bool   // needs the versioned bucket
	writes   bool   // writes beyond planting its fixture, or needs bodies: not in fixture judge
	costly   bool   // hundreds of PUTs: only with --costly, or when --only names it
	// impact is what a client that follows S3's rules experiences, for each
	// severity (or difference) a finding against the check's rule can have.
	impact map[severity]string
	// owns are the shared rules the check's own rule includes: a finding
	// against one is the check's, with its impact; one against any other
	// shared rule names that rule.
	owns []*rule
	// plants is what the check writes, where its fixture cannot be named
	// by planting it in no store (explain); asks is what it sends and
	// compares.
	plants, asks string
	run          func(t *checkRun) error
}

// finding is one thing a check found, and the exchanges that show it.
type finding struct {
	Severity severity `json:"severity"` // silent, stop or minor; differs; or note
	Text     string   `json:"text"`
	// Rule and Doc are the documented rule the finding breaks when it is not
	// the check's own: a listing that leaves out a key breaks what AWS
	// documents of every listing, whatever the check asked.
	Rule   string `json:"rule,omitempty"`
	Doc    string `json:"doc,omitempty"`
	Impact string `json:"impact,omitempty"` // what a client that follows S3's rules experiences
	// Exchanges are the result's exchanges that show it, by their index
	// from 0: at least the one whose answer it judges.
	Exchanges []int `json:"exchanges,omitempty"`
	// Expected and Actual are, where the check computes them, what S3
	// answers and what the store answered: a listing's entries, relative to
	// the check's prefix, or a write's status and what reading it back gave.
	Expected []string `json:"expected,omitempty"`
	Actual   []string `json:"actual,omitempty"`
}

// result is a check's outcome, as the receipt records it.
type result struct {
	ID       string    `json:"id"`
	Group    group     `json:"group"`
	Rule     string    `json:"rule"`
	Basis    basis     `json:"basis"`
	Doc      string    `json:"doc,omitempty"` // the AWS page that states a documented rule
	Verdict  verdict   `json:"verdict"`
	Severity severity  `json:"severity,omitempty"` // a deviation's: its worst finding's
	Findings []finding `json:"findings,omitempty"`
	Refused  []string  `json:"refused,omitempty"` // fixture keys the store refused, with its answer
	Error    string    `json:"error,omitempty"`
	// SkippedBy is a skipped check's cause: the run, which lacks what the
	// check needs, or the store.
	SkippedBy skipCause `json:"skipped_by,omitempty"`
	Seconds   float64   `json:"seconds"` // how long the check took
	// Puts and Requests count the check's own: its exchanges, and the PUTs
	// among them.
	Puts      int        `json:"puts"`
	Requests  int        `json:"requests"`
	Exchanges []exchange `json:"exchanges,omitempty"`
}

// unjudgedListing reports whether f is a listing the store answered with
// a server error while it answered others (unanswered): a note that cites
// a GET.
func (r *result) unjudgedListing(f finding) bool {
	return f.Severity == remark && len(f.Exchanges) > 0 && f.Exchanges[0] < len(r.Exchanges) && r.Exchanges[f.Exchanges[0]].Method == http.MethodGet
}

// lead is the finding a result's verdict comes from: the first of its
// worst severity, or of its difference; nil for a check that found nothing.
func (r *result) lead() *finding {
	want := r.Severity
	if r.Verdict == differs {
		want = difference
	}
	for i, f := range r.Findings {
		if f.Severity == want {
			return &r.Findings[i]
		}
	}
	return nil
}

// checkRun is one check's run: its prefix, its stores, what it sent and found.
type checkRun struct {
	ctx     context.Context
	chk     *check // nil outside a check (the preflight)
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
	unjudged map[string]failedProbe
	refusals []int   // the exchanges in which the store refused a fixture key
	patience backoff // how its fixture writes wait out throttling
}

// failedProbe is why a probe's write got no usable answer.
type failedProbe struct {
	why       string
	server    bool  // the store answered it with a 5xx that is not throttling: about the key, not the run
	exchanges []int // the write's last exchange
}

// find records f: shown by f.Exchanges (none given: the latest exchange),
// breaking r (nil: the check's own rule). A deviation makes the check
// deviate, its worst severity the check's; a difference makes it differ
// unless it deviates; a remark changes no verdict.
func (t *checkRun) find(f finding, r *rule) {
	if f.Exchanges == nil {
		f.Exchanges = t.latest()
	}
	switch {
	case r != nil && (t.chk == nil || !slices.Contains(t.chk.owns, r)):
		f.Rule, f.Doc, f.Impact = r.text, r.doc, r.impact[f.Severity]
	case t.chk != nil:
		f.Impact = t.chk.impact[f.Severity]
	}
	switch f.Severity {
	case remark:
	case difference:
		if t.res.Verdict != deviates {
			t.res.Verdict = differs
		}
	default:
		t.res.Verdict = deviates
		if rank(f.Severity) > rank(t.res.Severity) {
			t.res.Severity = f.Severity
		}
	}
	t.res.Findings = append(t.res.Findings, f)
}

// deviate records a finding against the check's documented rule, shown by
// the latest exchange.
func (t *checkRun) deviate(sev severity, format string, args ...any) {
	t.find(finding{Severity: sev, Text: fmt.Sprintf(format, args...)}, nil)
}

// findOn records a finding of sev against the check's own rule, shown by
// the exchanges ev.
func (t *checkRun) findOn(ev []int, sev severity, format string, args ...any) {
	t.find(finding{Severity: sev, Text: fmt.Sprintf(format, args...), Exchanges: ev}, nil)
}

// differ records a difference from what AWS does where it promises
// nothing, shown by the latest exchange; it never outranks a deviation.
func (t *checkRun) differ(format string, args ...any) {
	t.find(finding{Severity: difference, Text: fmt.Sprintf(format, args...)}, nil)
}

func rank(s severity) int { return slices.Index([]severity{"", minor, stop, silent}, s) }

// latest is the index of the check's latest exchange, as a finding cites
// it; none before the check's first.
func (t *checkRun) latest() []int {
	if n := len(t.res.Exchanges); n > 0 {
		return []int{n - 1}
	}
	return nil
}

// mark is where the check's next exchange will be; since is every exchange
// from a mark on, the span of a judgment that took several.
func (t *checkRun) mark() int { return len(t.res.Exchanges) }

func (t *checkRun) since(mark int) []int {
	var out []int
	for i := mark; i < len(t.res.Exchanges); i++ {
		out = append(out, i)
	}
	return out
}

// key is name under the check's prefix.
func (t *checkRun) key(name string) string { return t.prefix + name }

// rel is key relative to the check's prefix, for findings.
func (t *checkRun) rel(key string) string { return strings.TrimPrefix(key, t.prefix) }

// send sends r to s once, recording the exchange.
func (t *checkRun) send(s *store, r *request) (*response, error) {
	if t.phase == fixtureOnly { // a dry run sends nothing
		return nil, errPlanted
	}
	t.res.Requests++
	resp, err := s.send(t.ctx, r)
	e := record(r, resp, err, t.scrub)
	e.Versioned = s.name == versionsStore
	t.res.Exchanges = append(t.res.Exchanges, e)
	return resp, err
}

// write sends a request that writes: its intent journaled before it is
// sent, and its outcome after (acked, with the version it made; refused,
// when the store answered that nothing was made). A write whose answer is
// lost, or a server error, leaves the intent alone: the cleanup recovers
// it. A 200 whose body is an S3 error made nothing.
func (t *checkRun) write(s *store, intent op, r *request) (*response, error) {
	if t.phase == fixtureOnly { // a dry run names the write, as done and versioned
		t.collect(r.Key)
		return &response{Status: http.StatusOK, Header: http.Header{"X-Amz-Version-Id": {"dry-run"}}}, nil
	}
	if err := t.j.add(entry{Store: s.name, Op: intent, Key: r.Key}); err != nil {
		return nil, err
	}
	if intent == opPut {
		t.res.Puts++
	}
	resp, err := t.send(s, r)
	if err != nil {
		return nil, err
	}
	outcome := entry{Store: s.name, Key: r.Key}
	switch {
	case acked(resp):
		outcome.Op, outcome.VersionID = opAcked, resp.Header.Get("X-Amz-Version-Id")
	case resp.Status/100 == 2, resp.Status/100 == 4:
		outcome.Op = opRefused
	default:
		return resp, nil
	}
	return resp, t.j.add(outcome)
}

// put writes an object at key (absolute) on s.
func (t *checkRun) put(s *store, key string, body []byte, h http.Header) (*response, error) {
	return t.write(s, opPut, &request{Method: http.MethodPut, Key: key, Body: body, Header: h})
}

// del deletes key on s (a delete marker on a versioned bucket).
func (t *checkRun) del(s *store, key string) (*response, error) {
	return t.write(s, opDelete, &request{Method: http.MethodDelete, Key: key})
}

// get reads key on s.
func (t *checkRun) get(s *store, key string) (*response, error) {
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

// list sends one ListObjectsV2 request to the listing bucket, again while
// the store throttles it or answers with a server error, as a write is
// (patiently): one transient answer decides nothing. A server error that
// outlasts that is judged by unanswered. A start-after outside the bound
// rule is a bug in the check: AWS refuses it, so its answer would prove
// nothing.
func (t *checkRun) list(q listQuery) (*listPage, error) {
	if !safeBound(q.StartAfter) {
		return nil, fmt.Errorf("the check sends start-after %q, which S3 refuses as a bound", q.StartAfter)
	}
	resp, err := t.patiently(func() (*response, error) { return t.send(t.bucket, q.request()) })
	if err != nil {
		return nil, timeout(err)
	}
	p, err := t.page(q, resp)
	return p, t.unanswered(err, func() (*response, error) { return t.send(t.bucket, listQuery{Prefix: t.prefix, MaxKeys: 1}.request()) })
}

// unanswered judges a listing the store still answers with a server error
// (not throttling, not 501) after the patient retries. If the store
// answers a control listing of the check's prefix (sent once, only then),
// the error is the listing's: it is not judged, a note citing its
// exchange, and errStopped ends that listing alone; the check goes on.
// If the control fails too, the store is down, which says nothing of it:
// err stands, an error of the run. Any other err stands as it is.
func (t *checkRun) unanswered(err error, control func() (*response, error)) error {
	var se *statusError
	if t.chk == nil || !errors.As(err, &se) || se.Status/100 != 5 || se.Status == http.StatusNotImplemented || operational(se.Status, se.Code) {
		return err
	}
	at := t.latest()
	if resp, cerr := control(); cerr != nil || !acked(resp) {
		return err
	}
	t.find(finding{Severity: remark, Text: "this listing answers " + se.Error() + ", while a listing of the check's prefix answers", Exchanges: at}, nil)
	return errStopped
}

// request is q as a request to the listing bucket.
func (q listQuery) request() *request {
	return &request{Method: http.MethodGet, Query: q.params()}
}

// page reads the answer to q: a page, judged for what it holds against
// what q asked (shape), or the store's refusal as a statusError.
func (t *checkRun) page(q listQuery, resp *response) (*listPage, error) {
	if resp.Status != http.StatusOK {
		return nil, &statusError{resp.Status, errorCode(resp.Body)}
	}
	p, err := parseList(resp.Body)
	if err != nil {
		return nil, t.unreadable("ListObjectsV2", &ruleEncodedList, resp.Body, err)
	}
	p.exchanges = t.latest()
	t.shape(q, p)
	return p, nil
}

// shape checks what a page holds against what was asked: no key outside
// the prefix; with a delimiter, no key holding it past the prefix (it
// belongs in a common prefix), and each common prefix the prefix, more
// bytes, then the delimiter.
func (t *checkRun) shape(q listQuery, p *listPage) {
	if !utf8.ValidString(q.Prefix) {
		return // how such a prefix is read is not promised (prefix-invalid-utf8 asks)
	}
	for _, k := range p.Keys {
		switch {
		case !strings.HasPrefix(k, q.Prefix):
			t.breaks(&ruleShape, silent, "prefix %s returns %s, outside it", quote(t.rel(q.Prefix)), quote(t.rel(k)))
		case q.Delimiter != "" && strings.Contains(k[len(q.Prefix):], q.Delimiter):
			t.breaks(&ruleShape, stop, "delimiter %s: key %s is returned whole, not rolled up into a common prefix", quote(q.Delimiter), quote(t.rel(k)))
		}
	}
	for _, cp := range p.Prefixes {
		rest, ok := strings.CutPrefix(cp, q.Prefix)
		if q.Delimiter == "" || !ok || rest == "" || !strings.HasSuffix(rest, q.Delimiter) || strings.Index(rest, q.Delimiter) != len(rest)-len(q.Delimiter) {
			t.breaks(&ruleShape, stop, "prefix %s, delimiter %s: common prefix %s is not the prefix, more bytes and the delimiter", quote(t.rel(q.Prefix)), quote(q.Delimiter), quote(t.rel(cp)))
		}
	}
}

// pageLimit bounds every walk: a store that never ends a listing is a
// finding, not a hang of the tool.
const pageLimit = 5000

// walk lists q to its end by continuation tokens and returns every entry
// (keys and common prefixes, in the order sent, page by page) and the
// pages. A truncated page without a token, a final page with one, or a
// token the walk already followed ends it with a finding and errStopped.
func (t *checkRun) walk(q listQuery) ([]string, []*listPage, error) {
	return t.walkWith(q, t.list)
}

// walkWith is walk, each page asked with list.
func (t *checkRun) walkWith(q listQuery, list func(listQuery) (*listPage, error)) ([]string, []*listPage, error) {
	var got []string
	var pages []*listPage
	seen := map[string]bool{}
	bound := q.StartAfter
	for len(pages) < pageLimit {
		p, err := list(q)
		if err != nil {
			return got, pages, err
		}
		pages = append(pages, p)
		got = append(got, t.pastBound(bound, merge(p.Keys, p.Prefixes))...)
		switch {
		case !p.Truncated && p.Token != "":
			t.breaks(&ruleTokens, stop, "page %d is final (IsTruncated false) but holds a continuation token", len(pages))
			return got, pages, errStopped
		case !p.Truncated:
			return got, pages, nil
		case p.Token == "":
			t.breaks(&ruleTokens, stop, "page %d is truncated with no continuation token", len(pages))
			return got, pages, errStopped
		case seen[p.Token]:
			t.breaks(&ruleTokens, stop, "page %d returns a continuation token already followed", len(pages))
			return got, pages, errStopped
		}
		seen[p.Token] = true
		q.Token, q.StartAfter = p.Token, ""
	}
	t.breaks(&ruleTokens, stop, "the listing did not end within %d pages", pageLimit)
	return got, pages, errStopped
}

// breaks records a finding against the shared rule r, shown by the latest
// exchange.
func (t *checkRun) breaks(r *rule, sev severity, format string, args ...any) {
	t.find(finding{Severity: sev, Text: fmt.Sprintf(format, args...)}, r)
}

// pastBound is the entries a page returned past bound; each one at or
// before it is a finding: S3 lists only what follows start-after (AWS
// documents it for common prefixes too). A client can see such an entry
// against its own bound, so it is a stop, and it is not then counted as an
// extra.
func (t *checkRun) pastBound(bound string, entries []string) []string {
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
		t.breaks(&ruleBound, stop, "start-after %s returns %s, not after it", quote(t.rel(bound)), clip(before))
	}
	return out
}

// listAll walks q to its end and returns its pages as one: a store may
// end a page before max-keys with a token, so a check that judges a whole
// listing must read every page. ok reports whether the walk reached the
// end; when it did not, there is nothing to judge, and err is the error of
// the run, or nil for a walk that stopped early with its finding recorded.
func (t *checkRun) listAll(q listQuery) (p *listPage, ok bool, err error) {
	_, pages, err := t.walk(q)
	switch {
	case errors.Is(err, errStopped):
		return nil, false, nil
	case err != nil:
		return nil, false, err
	}
	// walk has reported what is not after the bound; it is left out here too
	notAfter := func(k string) bool { return q.StartAfter != "" && k <= q.StartAfter }
	all := &listPage{EncodingType: "url"}
	for _, pg := range pages {
		all.Keys = append(all.Keys, slices.DeleteFunc(slices.Clone(pg.Keys), notAfter)...)
		all.Prefixes = append(all.Prefixes, slices.DeleteFunc(slices.Clone(pg.Prefixes), notAfter)...)
		all.Objects = append(all.Objects, pg.Objects...)
		all.exchanges = append(all.exchanges, pg.exchanges...)
		if pg.EncodingType != "url" {
			all.EncodingType = pg.EncodingType
		}
	}
	return all, true, nil
}

// errStopped is a walk that could not reach the end of its listing: the
// deviation is recorded (stop: a client sees it), and the check ends
// there rather than call the keys it never reached missing.
var errStopped = errors.New("the listing stopped early")

// walkExpect walks q, compares what it lists with want, and returns the
// pages for a check that judges them too. A walk that stopped early has
// its finding recorded and is not compared (the keys it never reached are
// not missing): it returns no pages and no error, and the check goes on
// with its other listings.
func (t *checkRun) walkExpect(what string, q listQuery, want []string) ([]*listPage, error) {
	got, pages, err := t.walk(q)
	switch {
	case errors.Is(err, errStopped):
		return nil, nil
	case err != nil:
		return nil, err
	}
	t.expect(what, got, want, exchangesOf(pages))
	return pages, nil
}

// exchangesOf is the exchanges pages were read from, in order.
func exchangesOf(pages []*listPage) []int {
	var out []int
	for _, p := range pages {
		out = append(out, p.exchanges...)
	}
	return out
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
func (t *checkRun) listVersions(q versionsQuery) (*versionsPage, error) {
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
	resp, err := t.patiently(func() (*response, error) { return t.send(t.vers, &request{Method: http.MethodGet, Query: p}) })
	if err != nil {
		return nil, timeout(err)
	}
	if resp.Status != http.StatusOK {
		return nil, t.unanswered(&statusError{resp.Status, errorCode(resp.Body)}, func() (*response, error) {
			return t.send(t.vers, &request{Method: http.MethodGet, Query: [][2]string{{"versions", ""}, {"prefix", t.prefix}, {"max-keys", "1"}}})
		})
	}
	vp, err := parseVersions(resp.Body)
	if err != nil {
		return nil, t.unreadable("ListObjectVersions", &ruleEncodedVersions, resp.Body, err)
	}
	return vp, nil
}

// unreadable judges a 200 answer to a listing (what) asked with
// encoding-type=url, under the rule r, that cannot be read. Two kinds are the store's, and a client sees them: one that holds
// what XML 1.0 cannot carry (a C0 control, raw or as a character
// reference; bytes that are not UTF-8), and one that says EncodingType url
// while a value in it does not decode, which a client decoding as the AWS
// SDKs do cannot read. Each is a stop, naming the element, and the listing
// ends there (errStopped). Anything else is an error of the check.
func (t *checkRun) unreadable(what string, r *rule, body []byte, err error) error {
	var u *undecodable
	if errors.As(err, &u) {
		t.breaks(r, stop, "a 200 answer to %s says EncodingType url, but %v", what, u)
		return errStopped
	}
	elem, ok := unXML(body)
	if !ok {
		return err
	}
	t.breaks(r, stop, "a 200 answer to %s asked with encoding-type=url is not XML: <%s> holds what XML 1.0 cannot carry (%v)", what, elem, err)
	return errStopped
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
