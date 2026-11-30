// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"cmp"
	"context"
	"encoding/xml"
	"errors"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"regexp"
	"slices"
	"strings"
	"text/tabwriter"
	"time"
)

// runner runs checks against a bucket and, for the versions checks, a
// versioned bucket.
type runner struct {
	bucket, vers *store // vers may be nil
	root         string // the run's prefix
	j            *journal
	scrub        redactor
	timeout      time.Duration
	// patience and cleanupPatience are how fixture writes and the cleanup
	// wait out throttling and server errors.
	patience, cleanupPatience backoff
	// bucketVersioning is the bucket's versioning status ("Enabled" or
	// "Suspended") as the preflight of a run that writes found it, "" when
	// off or not known.
	bucketVersioning string
	phase            phase
	stored           map[string]bool      // readOnly: the keys a fixture plant run stored (its journal); nil: all
	collect          func(keys ...string) // fixtureOnly: receives each check's fixture keys and writes
	done             func(*result)        // if set, called with each result as its check finishes
	// preflightRequests and cleanupRequests are how many requests the
	// preflight and the cleanup sent: the checks' are in their results.
	preflightRequests, cleanupRequests int
}

// skipCause is what made a check skipped: the run, which lacks what the
// check needs (an expectation never names it), or the store, which refused
// fixture keys the check needs or whose answers judge nothing.
type skipCause string

const (
	skippedByRun   skipCause = "run"
	skippedByStore skipCause = "store"
)

// phase is which part of a check a run does. A full run plants each
// fixture, judges it and cleans up; the other phases split that across
// runs: plant once (plantOnly, journal kept), judge as often as wanted
// (readOnly, on a store that holds the fixtures), clean up with the
// cleanup command.
type phase int

const (
	full        phase = iota
	plantOnly         // plant the listing checks' fixtures, judge nothing
	readOnly          // judge fixtures the store already holds; write nothing
	fixtureOnly       // only name the fixtures and writes, sending nothing (fixture export, the banner's count)
)

// preflightName is the object the preflight writes under the run's prefix
// in each bucket, the run's first write.
const preflightName = "preflight"

// errPlanted ends a check once its fixture is planted or named.
var errPlanted = errors.New("fixture planted")

// run runs the checks in order and returns their results. A check that
// needs the versioned bucket when there is none is skipped; one the
// context ends is not run.
func (r *runner) run(ctx context.Context, checks []check) []*result {
	var out []*result
	for _, c := range checks {
		if ctx.Err() != nil {
			break
		}
		res := &result{ID: c.id, Group: c.group, Rule: c.rule, Basis: c.basis, Doc: c.doc, Verdict: conforms}
		out = append(out, res)
		switch {
		case c.writes && r.phase != full:
			r.skip(res, skippedByRun, "writes objects: only in a full run")
			continue
		case c.versions && r.vers == nil:
			r.skip(res, skippedByRun, "needs --versions-bucket")
			continue
		}
		t := &checkRun{ctx: ctx, chk: &c, bucket: r.bucket, vers: r.vers, prefix: r.root + c.id + "/", res: res, j: r.j, scrub: r.scrub,
			phase: r.phase, stored: r.stored, collect: r.collect, patience: r.patience}
		var refused *fixtureRefused
		var unjudged *notJudged
		start := time.Now()
		err := c.run(t)
		res.Seconds = time.Since(start).Round(time.Microsecond).Seconds()
		switch {
		case errors.Is(err, errPlanted) && r.phase == fixtureOnly:
			out = out[:len(out)-1]
		case errors.Is(err, errPlanted):
			res.Verdict = planted
		case errors.Is(err, errStopped):
			// a listing ended early; its finding is recorded
		case errors.Is(err, errTimeout):
			t.breaks(&ruleAnswered, stop, "a request got no answer within %s: %v", r.timeout, err)
		case errors.As(err, &refused), errors.As(err, &unjudged):
			res.Verdict, res.Error, res.SkippedBy = skipped, err.Error(), skippedByStore
		case err != nil && (res.Verdict == deviates || res.Verdict == differs):
			res.Error = err.Error() // what it found stands; the check did not finish
		case err != nil:
			res.Verdict, res.Error = failed, err.Error()
		}
		r.finish(res)
	}
	return out
}

// skip ends res skipped by cause, saying why.
func (r *runner) skip(res *result, cause skipCause, why string) {
	res.Verdict, res.Error, res.SkippedBy = skipped, why, cause
	r.finish(res)
}

// finish scrubs what res quotes of the store's answers, and reports res
// done.
func (r *runner) finish(res *result) {
	// Findings and errors quote keys and URLs: they are scrubbed too.
	res.Error = r.scrub.text(res.Error)
	for i := range res.Findings {
		f := &res.Findings[i]
		f.Text = r.scrub.text(f.Text)
		for _, entries := range [][]string{f.Expected, f.Actual} { // a listing's may be another's sent back
			for j, e := range entries {
				entries[j] = r.scrub.text(e)
			}
		}
	}
	for i, k := range res.Refused {
		res.Refused[i] = r.scrub.text(k) // with the store's answer
	}
	if r.done != nil {
		r.done(res)
	}
}

// plannedWrites is about how many objects a run of phase writes for
// checks, with the versioned bucket or without: a dry run that names each
// fixture key and each write a check makes before its first request, and
// sends nothing. A check's writes after its first request (a probe, a
// conditional write) are not counted.
func plannedWrites(checks []check, ph phase, versions bool) int {
	n := 0
	r := &runner{root: "dry-run/", scrub: keep, phase: fixtureOnly, collect: func(keys ...string) { n += len(keys) }}
	if versions {
		r.vers = &store{name: versionsStore} // never sent to
	}
	var dry []check
	for _, c := range checks {
		if !c.writes || ph == full {
			c.writes = false // in a dry run, a check that writes names its writes too
			dry = append(dry, c)
		}
	}
	r.run(context.Background(), dry)
	return n
}

// banner says, before the run's first request, what it is about to do and
// where it keeps its record.
func (o *options) banner(w io.Writer, r *runner, jpath string, checks []check) {
	fmt.Fprintf(w, "%s %s: checking %s\n", name, buildVersion(), cmp.Or(o.target, o.recordedEndpoint()))
	tw := tabwriter.NewWriter(w, 0, 4, 2, ' ', 0)
	fmt.Fprintf(tw, "  endpoint\t%s, region %s\n", o.recordedEndpoint(), o.region)
	buckets := o.bucket
	if o.versions != "" {
		buckets += ", versioned: " + o.versions
	}
	fmt.Fprintf(tw, "  buckets\t%s\n", buckets)
	fmt.Fprintf(tw, "  prefix\t%s\n", r.root)
	switch n := plannedWrites(checks, o.phase, r.vers != nil); {
	case o.phase == readOnly:
		fmt.Fprintf(tw, "  writes\tnothing: it judges the fixture under the prefix\n")
	case o.keep:
		fmt.Fprintf(tw, "  writes\tabout %d objects, kept (about %d requests besides the listings)\n", n, n)
	default:
		// A PUT each, and the cleanup's DELETE and its proof.
		fmt.Fprintf(tw, "  writes\tabout %d objects, then deletes them (about %d requests with the cleanup's, besides the listings)\n", n, 3*n)
	}
	if jpath != "" {
		fmt.Fprintf(tw, "  journal\t%s: keep it until the cleanup succeeds\n", jpath)
	}
	for _, f := range [][2]string{{"receipt", o.receipt}, {"junit", o.junit}, {"expect", o.expect}} {
		if f[1] != "" {
			fmt.Fprintf(tw, "  %s\t%s\n", f[0], f[1])
		}
	}
	tw.Flush()
	if o.phase != readOnly {
		fmt.Fprintln(w, "Use a scratch bucket without Object Lock, replication or event notifications: the run writes objects there and deletes them.")
	}
}

// progressLine is a check's line as it finishes: its verdict and, if it
// has any, its severity and first finding, else why it has none.
func progressLine(res *result) string {
	line := fmt.Sprintf("%-24s %-9s", res.ID, res.Verdict)
	switch lead := res.lead(); {
	case lead != nil:
		line += fmt.Sprintf(" %-6s %s", res.Severity, lead.Text)
	case res.Error != "":
		line += " " + res.Error
	}
	return strings.TrimRight(line, " ")
}

// preflight checks that the bucket answers a listing of the run's prefix,
// and that the versioned bucket, if given, has versioning on and nothing
// under the run's prefix, before anything is written to either: a write
// whose answer is lost is recovered by listing its key's versions, and
// those must all be the run's.
func (r *runner) preflight(ctx context.Context) error {
	sent := sentBy(r.bucket, r.vers)
	defer func() { r.preflightRequests = sentBy(r.bucket, r.vers) - sent }()
	t := &checkRun{ctx: ctx, bucket: r.bucket, prefix: r.root, res: &result{}, j: r.j, scrub: r.scrub}
	p, err := t.list(listQuery{Prefix: r.root, MaxKeys: 1})
	if err != nil {
		return fmt.Errorf("bucket %s: %w", r.bucket.bucket, err)
	}
	switch {
	case r.phase != readOnly && len(p.Keys) > 0:
		return fmt.Errorf("bucket %s: the run's prefix %q already holds objects", r.bucket.bucket, r.root)
	case r.phase == readOnly && len(p.Keys) == 0:
		return fmt.Errorf("bucket %s: %q holds no fixture to judge (plant one with fixture plant, or serve fixture export's)", r.bucket.bucket, r.root)
	}
	if r.vers != nil {
		switch status, err := versioning(ctx, r.vers); {
		case err != nil:
			return fmt.Errorf("versions bucket %s: its versioning status: %w", r.vers.bucket, err)
		case status != "Enabled":
			return fmt.Errorf("versions bucket %s: versioning is not on (%q)", r.vers.bucket, status)
		}
	}
	if r.phase != readOnly {
		// Asked, not required: credentials may not read it, a store may not
		// answer it. A versioned bucket keeps what a plain delete hides.
		r.bucketVersioning, _ = versioning(ctx, r.bucket)
		// Hidden entries: a version behind a delete marker. A lost write's
		// recovery deletes every version of its key, so they must all be the
		// run's. A bucket known to version must list them; on the other, a
		// store that does not (501) is left to recovery to report.
		for _, s := range []*store{r.bucket, r.vers} {
			if s == nil {
				continue
			}
			if err := r.unused(ctx, s, s == r.vers || r.bucketVersioning != ""); err != nil {
				return fmt.Errorf("bucket %s: %w", s.bucket, err)
			}
		}
	}
	if r.phase == full || r.phase == plantOnly {
		// May we write? One empty object, journaled and deleted at the end
		// with the rest; credentials that may list but not write fail here,
		// not as a fixture every check finds empty.
		for _, s := range []*store{r.bucket, r.vers} {
			if s == nil {
				continue
			}
			resp, err := t.put(s, r.root+preflightName, nil, nil)
			if err != nil {
				return fmt.Errorf("bucket %s: %w", s.bucket, err)
			}
			if !acked(resp) {
				return fmt.Errorf("bucket %s: a PUT under the run's prefix answers %d %s", s.bucket, resp.Status, errorCode(resp.Body))
			}
		}
	}
	return nil
}

// versioning is s's versioning status as GetBucketVersioning answers it:
// "Enabled", "Suspended", or "" (never enabled). Any other answer is an
// error.
func versioning(ctx context.Context, s *store) (string, error) {
	resp, err := s.send(ctx, &request{Method: http.MethodGet, Query: [][2]string{{"versioning", ""}}})
	if err != nil {
		return "", err
	}
	var v struct{ Status string }
	if resp.Status != http.StatusOK || xml.Unmarshal(resp.Body, &v) != nil {
		return "", &statusError{resp.Status, errorCode(resp.Body)}
	}
	return v.Status, nil
}

// unused checks that s holds no version under the run's prefix. A store
// that does not list versions at all (501) passes, unless strict: its
// recovery never deletes by version. Any other failure is an error: it
// says nothing about what the prefix holds, and a lost write's recovery
// deletes every version of its key.
func (r *runner) unused(ctx context.Context, s *store, strict bool) error {
	resp, err := s.send(ctx, &request{Method: http.MethodGet, Query: [][2]string{{"versions", ""}, {"encoding-type", "url"}, {"prefix", r.root}, {"max-keys", "1"}}})
	if err != nil {
		return err
	}
	if code := errorCode(resp.Body); resp.Status != http.StatusOK || code != "" {
		if resp.Status == http.StatusNotImplemented && !strict {
			return nil
		}
		return fmt.Errorf("listing the run's prefix's versions, to see it holds none: %d %s", resp.Status, code)
	}
	vp, err := parseVersions(resp.Body)
	if err != nil {
		return err
	}
	if len(vp.Entries) > 0 || vp.Truncated {
		return fmt.Errorf("the run's prefix %q already holds versions", r.root)
	}
	return nil
}

// exit is the exit status of the run rc records: 2 if it did not
// complete (a preflight that failed, an interruption) or its cleanup could
// not show everything deleted, else its checks'.
func (rc *receipt) exit() int {
	if !rc.Completed || rc.Cleanup.State == cleanupLeft || rc.Cleanup.State == cleanupNotRun {
		return 2
	}
	return checksExit(rc.Results)
}

// checksExit is the exit status the results give: 2 if a check could not
// be judged or finish (a deviation then an error), else 1 if one deviates,
// else 0.
func checksExit(results []*result) int {
	switch {
	case slices.ContainsFunc(results, func(r *result) bool {
		return r.Verdict == failed || r.Error != "" && (r.Verdict == deviates || r.Verdict == differs)
	}):
		return 2
	case slices.ContainsFunc(results, func(r *result) bool { return r.Verdict == deviates }):
		return 1
	}
	return 0
}

// account matches a 32-hex host label (an R2 account id) and the like.
var account = regexp.MustCompile(`\b[0-9a-f]{32}\b`)

// secretElements are the fields of S3 answers that echo the request's
// signing material or the caller's identity, matched in bytes that need
// not be UTF-8.
var secretElements = regexp.MustCompile(`(?s)<(AWSAccessKeyId|StringToSign|StringToSignBytes|CanonicalRequest|CanonicalRequestBytes|SignatureProvided|HostId|ID|DisplayName)>.*?</(AWSAccessKeyId|StringToSign|StringToSignBytes|CanonicalRequest|CanonicalRequestBytes|SignatureProvided|HostId|ID|DisplayName)>`)

// redactHost is the endpoint as a receipt records it: scheme and host,
// with account-like labels masked unless keep.
func redactHost(scheme, host string, keep bool) string {
	if !keep {
		host = account.ReplaceAllString(host, "ACCOUNT")
	}
	return scheme + "://" + host
}

// redactor removes from what a store sent what identifies the caller.
type redactor func([]byte) []byte

func (r redactor) text(s string) string { return string(r([]byte(s))) }

// scrubber is the redactor of a run: signing echoes and owner ids, every
// access key id, secret key and session token the run has signed with
// (secrets), and the endpoint host's account-like labels, in bytes that
// need not be UTF-8. Each is scrubbed whatever its length: one of 16
// bytes or more (alone) wherever it appears, a shorter one (a local
// store's key id, such as "minioadmin" or "test") where it stands alone,
// not inside a longer run of letters and digits, which would shred
// ordinary text ("IsLatest" holds "test").
func scrubber(secrets *signingSecrets, labels []string) redactor {
	return func(b []byte) []byte {
		b = secretElements.ReplaceAll(b, []byte("<$1>REDACTED</$1>"))
		var known []string
		if secrets != nil {
			known = secrets.list()
		}
		for _, s := range append(known, labels...) {
			if s == "" {
				continue
			}
			for _, spelled := range spellings(s) {
				b = redact(b, []byte(spelled), len(s) >= alone)
			}
		}
		return b
	}
}

// alone is the length from which a secret is scrubbed wherever it
// appears: a real key id, token or account id.
const alone = 16

// redact replaces each s in b with REDACTED: anywhere, or only where s is
// not part of a longer run of ASCII letters and digits.
func redact(b, s []byte, anywhere bool) []byte {
	if anywhere {
		return bytes.ReplaceAll(b, s, []byte("REDACTED"))
	}
	word := func(i int) bool { return i >= 0 && i < len(b) && isAlnum(b[i]) }
	var out []byte
	for i := 0; ; {
		j := bytes.Index(b[i:], s)
		if j < 0 {
			return append(out, b[i:]...)
		}
		j += i
		end := j + len(s)
		if word(j-1) || word(end) {
			out = append(out, b[i:end]...)
		} else {
			out = append(append(out, b[i:j]...), "REDACTED"...)
		}
		i = end
	}
}

func isAlnum(c byte) bool {
	return 'a' <= c && c <= 'z' || 'A' <= c && c <= 'Z' || '0' <= c && c <= '9'
}

// spellings are the ways a store can send s back: as it is, and
// percent-encoded as a query or a path encodes it, its escapes in either
// case (a session token holds +, / and =; encoding-type=url encodes them).
func spellings(s string) []string {
	out := []string{s}
	for _, e := range []string{url.QueryEscape(s), url.PathEscape(s)} {
		for _, f := range []string{e, hexEscape.ReplaceAllStringFunc(e, strings.ToLower)} {
			if !slices.Contains(out, f) {
				out = append(out, f)
			}
		}
	}
	return out
}

var hexEscape = regexp.MustCompile(`%[0-9A-F]{2}`)

// keep is the redactor that keeps everything (a fixture is not sent).
func keep(b []byte) []byte { return b }

// writeFixture writes the keys the checks would plant under root as a
// fixture for a store that cannot be written to (swath-replay's .tsv: one
// object a line, empty, percent-escaped), and returns how many.
func writeFixture(path, root string, checks []check) (int, error) {
	var keys []string
	r := &runner{root: root, scrub: keep, phase: fixtureOnly, collect: func(ks ...string) { keys = append(keys, ks...) }}
	for _, res := range r.run(context.Background(), checks) {
		if res.Verdict == failed {
			return 0, fmt.Errorf("%s: %s", res.ID, res.Error)
		}
	}
	slices.Sort(keys)
	keys = slices.Compact(keys)
	var b strings.Builder
	b.WriteString("# key\tsize\tlast_modified_us\tetag (swath-replay's TSV fixture)\n")
	now := time.Now().UnixMicro()
	for _, k := range keys {
		fmt.Fprintf(&b, "%s\t0\t%d\t%%22d41d8cd98f00b204e9800998ecf8427e%%22\n", escape(k, true), now)
	}
	return len(keys), os.WriteFile(path, []byte(b.String()), 0o644)
}

// maxRoot bounds a run's prefix: the checks need room under it for keys of
// up to 1,025 bytes.
const maxRoot = 512

// runRoot is a run's prefix: the --prefix, a UTC stamp and 64 random bits
// in hex, so a run's objects are easy to find and never another run's,
// even of runs started in the same second (each passes the preflight
// before the other writes, and recovers what is under its own prefix).
func runRoot(prefix string, now time.Time, rand uint64) (string, error) {
	if prefix == "" || !strings.HasSuffix(prefix, "/") {
		return "", fmt.Errorf("--prefix %q: give a folder, ending in /", prefix)
	}
	root := fmt.Sprintf("%s%s-%016x/", prefix, now.UTC().Format("20060102T150405Z"), rand)
	return root, checkRoot(root)
}

// checkRoot refuses a run's prefix that leaves the checks no room.
func checkRoot(root string) error {
	if !strings.HasSuffix(root, "/") {
		return fmt.Errorf("the run's prefix %q: give a folder, ending in /", root)
	}
	if len(root) > maxRoot {
		return fmt.Errorf("the run's prefix is %d bytes; at most %d leave the checks room for 1,024-byte keys", len(root), maxRoot)
	}
	return nil
}
