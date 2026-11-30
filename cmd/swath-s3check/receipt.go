// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/varveio/swath/internal/buildinfo"
)

// receiptSchema is the version of the receipt's format: a reader refuses
// a receipt of another.
const receiptSchema = 1

// bodyLimit is how much of a response body a receipt keeps.
const bodyLimit = 64 << 10

// The headers an exchange records: the ones that say what a write was
// conditioned on and what it made. No other is recorded: a request's carry
// its signature, and an answer's may name the caller.
var (
	requestHeaders  = []string{"If-Match", "If-None-Match"}
	responseHeaders = []string{"ETag", "X-Amz-Version-Id", "X-Amz-Delete-Marker"}
)

// exchange is one request and its answer, as the receipt keeps them: of
// the headers, only the allowlisted ones; the body up to bodyLimit, base64
// when it is not UTF-8.
type exchange struct {
	Method        string            `json:"method"`
	Versioned     bool              `json:"versioned,omitempty"`    // sent to the versioned bucket
	Key           string            `json:"key,omitempty"`          // percent-escaped as sent: a key is bytes, JSON is text
	Query         string            `json:"query,omitempty"`        // each parameter as sent, in the order the check gave them (signed, they are sent sorted by name)
	Headers       map[string]string `json:"headers,omitempty"`      // the request's allowlisted headers (requestHeaders)
	RequestBody   string            `json:"request_body,omitempty"` // what a write sent: the checks' own bodies, text
	Status        int               `json:"status,omitempty"`
	RequestID     string            `json:"request_id,omitempty"`
	AnswerHeaders map[string]string `json:"answer_headers,omitempty"` // the answer's allowlisted headers (responseHeaders)
	Body          string            `json:"body,omitempty"`
	Base64        bool              `json:"base64,omitempty"`
	Truncated     bool              `json:"truncated,omitempty"`
	Error         string            `json:"error,omitempty"`
}

// allowed is h's headers named in names, each scrubbed, its values joined;
// nil when it has none of them.
func allowed(h http.Header, names []string, redact redactor) map[string]string {
	var out map[string]string
	for _, n := range names {
		if v := h.Values(n); len(v) > 0 {
			if out == nil {
				out = map[string]string{}
			}
			out[n] = redact.text(strings.Join(v, ", "))
		}
	}
	return out
}

// record is r and its answer as a receipt keeps them, everything the store
// sent passed through redact first: the body's bytes before they are cut
// or encoded, and a transport error (it names the request's URL).
func record(r *request, resp *response, err error, redact redactor) exchange {
	q := make([]string, len(r.Query))
	for i, p := range r.Query {
		q[i] = escape(redact.text(p[0]), false) + "=" + escape(redact.text(p[1]), false)
	}
	// A query and a key can carry what the store sent (a token, a marker):
	// they are scrubbed before they are escaped, as the body is.
	e := exchange{Method: r.Method, Key: escape(redact.text(r.Key), true), Query: strings.Join(q, "&"),
		Headers: allowed(r.Header, requestHeaders, redact), RequestBody: redact.text(string(r.Body))}
	if err != nil {
		e.Error = redact.text(err.Error())
		return e
	}
	e.Status, e.RequestID = resp.Status, redact.text(resp.Header.Get("X-Amz-Request-Id"))
	e.AnswerHeaders = allowed(resp.Header, responseHeaders, redact)
	b := redact(resp.Body)
	if len(b) > bodyLimit {
		b, e.Truncated = b[:bodyLimit], true
	}
	if utf8.Valid(b) {
		e.Body = string(b)
	} else {
		e.Body, e.Base64 = base64.StdEncoding.EncodeToString(b), true
	}
	return e
}

// receipt is one run: what was checked, where, how it ended, and every
// exchange of its checks.
type receipt struct {
	Schema   int       `json:"schema"` // receiptSchema
	Tool     string    `json:"tool"`
	Version  string    `json:"version"`
	Started  time.Time `json:"started"`
	Target   string    `json:"target,omitempty"` // what the operator named the store (--target)
	Endpoint string    `json:"endpoint"`         // scheme, host and path, or "redacted"
	Region   string    `json:"region"`
	Bucket   string    `json:"bucket"`
	Versions string    `json:"versions_bucket,omitempty"`
	Prefix   string    `json:"prefix"`
	Config   runConfig `json:"config"`
	Results  []*result `json:"results"`
	Requests counts    `json:"requests"`
	// Completed says every check selected ran; Stopped, when it is false,
	// why not.
	Completed bool    `json:"completed"`
	Stopped   string  `json:"stopped,omitempty"`
	Cleanup   cleaned `json:"cleanup"`
}

// runConfig is what repeating a run needs beyond its endpoint and
// buckets.
type runConfig struct {
	Seed        uint64 `json:"seed"`
	VirtualHost bool   `json:"virtual_host,omitempty"`
	Anonymous   bool   `json:"anonymous,omitempty"`
	Mode        string `json:"mode,omitempty"` // modePlant or modeJudge; "" a full run
	// Journal is the fixture plant run's journal a fixture judge run took the
	// stored fixture keys from, by file name: without it every fixture key
	// counts as stored.
	Journal string `json:"journal,omitempty"`
	// Only, Skip and Costly are the run's selection of checks, as given.
	Only    []string `json:"only,omitempty"`
	Skip    []string `json:"skip,omitempty"`
	Costly  bool     `json:"costly,omitempty"`
	Timeout string   `json:"timeout"` // how long a request could take
}

// The modes of a run that did part of each check, as a receipt names them.
const (
	modePlant = "plant" // fixture plant: it planted the fixtures and judged nothing
	modeJudge = "judge" // fixture judge: it judged fixtures the store held, and wrote nothing
)

// counts are the requests a run sent, by what sent them.
type counts struct {
	Checks    int `json:"checks"`    // the checks' exchanges, every one in the results
	Puts      int `json:"puts"`      // the PUTs among them
	Preflight int `json:"preflight"` // the preflight's, before any check: not in the results
	Cleanup   int `json:"cleanup"`   // the cleanup's, after the checks: not in the results
}

// cleanupState is how a run's cleanup ended.
type cleanupState string

const (
	cleanedUp    cleanupState = "clean"   // it deleted everything the run wrote
	cleanupLeft  cleanupState = "left"    // it could not show these deleted (Left)
	cleanupKept  cleanupState = "kept"    // --keep or fixture plant: no cleanup ran
	wroteNothing cleanupState = "nothing" // the run wrote nothing (fixture judge)
	// cleanupNotRun is a cleanup that could not start: the journal could
	// not be read back (Left says why), so nothing was deleted.
	cleanupNotRun cleanupState = "not run"
)

// cleaned is the cleanup's outcome.
type cleaned struct {
	State cleanupState `json:"state"`
	Left  []string     `json:"left,omitempty"` // what the store may still hold, with why
}

// cleanupOf is the outcome of a cleanup that left left, of a run that
// wrote (or not) and kept its objects (or not).
func cleanupOf(wrote, kept bool, left []string) cleaned {
	switch {
	case len(left) > 0:
		return cleaned{State: cleanupLeft, Left: left}
	case !wrote:
		return cleaned{State: wroteNothing}
	case kept:
		return cleaned{State: cleanupKept}
	}
	return cleaned{State: cleanedUp}
}

// tally sets the receipt's counts of the checks' requests from its results.
func (r *receipt) tally() {
	r.Requests.Checks, r.Requests.Puts = 0, 0
	for _, res := range r.Results {
		r.Requests.Puts += res.Puts
		r.Requests.Checks += res.Requests
	}
}

// buildVersion is the build, as -version, the header and the receipt give
// it: the version and revision build.sh links in (internal/buildinfo),
// which a release stamps with its tag.
func buildVersion() string {
	b := buildinfo.Read()
	if b.Revision == "" {
		return b.Version
	}
	return b.Version + " (" + b.Revision + ")"
}

// write writes the receipt to path: a new private file (the scrubber is
// targeted, not a guarantee), renamed over any file there, whose mode
// os.WriteFile would keep.
func (r *receipt) write(path string) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	return replaceFile(path, func(w io.Writer) error {
		_, err := w.Write(append(b, '\n'))
		return err
	})
}

// checkLines prints res as its check finishes, after prefix: its verdict
// and, if it has one, its severity and first finding, how many more there
// are and the error it ended on, else why it has none, and how many
// fixture keys the store refused. With verbose, a check that does not
// conform is followed by its rule, every other finding and every refusal.
func checkLines(w io.Writer, prefix string, res *result, verbose bool) {
	line := fmt.Sprintf("%s%-24s %-9s", prefix, res.ID, res.Verdict)
	lead := res.lead()
	if lead == nil && len(res.Findings) > 0 {
		lead = &res.Findings[0] // a remark of a check that conformed
	}
	switch {
	case lead != nil && lead.Severity == remark:
		line += " " + kindOf(remark) + ": " + lead.Text
		if n := len(res.Findings); n > 1 && !verbose {
			line += fmt.Sprintf(" (+%d more)", n-1)
		}
	case lead != nil:
		line += fmt.Sprintf(" %-6s %s", res.Severity, lead.Text)
		if n := len(res.Findings); n > 1 && !verbose {
			line += fmt.Sprintf(" (+%d more)", n-1)
		}
		if res.Error != "" { // it could not finish: say why
			line += "; then: " + res.Error
		}
	case res.Error != "":
		line += " " + res.Error
	}
	if len(res.Refused) > 0 && !verbose {
		line += fmt.Sprintf(" [%d fixture keys refused]", len(res.Refused))
	}
	fmt.Fprintln(w, strings.TrimRight(line, " "))
	if res.Verdict == conforms || !verbose {
		return
	}
	fmt.Fprintf(w, "    rule (%s): %s\n", res.Basis, res.Rule)
	for i, f := range res.Findings {
		if &res.Findings[i] != lead {
			fmt.Fprintf(w, "    also: %s %s\n", kindOf(f.Severity), f.Text)
		}
	}
	for _, k := range res.Refused {
		fmt.Fprintf(w, "    refused: %s\n", k)
	}
}

// summary prints how the run's checks ended, by verdict, and the requests
// it sent; then, when a check does not conform, or with verbose, what the
// verdicts, severities and kinds of finding the run holds mean.
func (r *receipt) summary(w io.Writer, verbose bool) {
	fmt.Fprintf(w, "%s: %s; %s\n", plural(len(r.Results), "check", "checks"), tallyVerdicts(r.Results), r.Requests)
	occurs := map[string]bool{}
	for _, res := range r.Results {
		occurs[string(res.Verdict)] = true
		if res.Error != "" && res.Verdict != skipped {
			occurs[string(failed)] = true // it could not finish
		}
		for _, f := range res.Findings {
			occurs[kindOf(f.Severity)] = true
			occurs[string(f.Severity)] = true
		}
	}
	odd := slices.ContainsFunc(r.Results, func(res *result) bool {
		return res.Verdict != conforms && res.Verdict != skipped && res.Verdict != planted // these explain themselves
	})
	if !odd && !verbose {
		return
	}
	for _, l := range legend {
		if occurs[l.term] {
			fmt.Fprintf(w, "%s%s: %s\n", map[bool]string{true: "  "}[l.sub], l.term, l.meaning)
		}
	}
	if !verbose {
		fmt.Fprintln(w, "-v shows each check's rule and every finding; the receipt keeps every request and answer.")
	}
}

// String is the counts as a run reports them.
func (c counts) String() string {
	return fmt.Sprintf("the checks sent %d requests (%d PUTs); the preflight %d, the cleanup %d", c.Checks, c.Puts, c.Preflight, c.Cleanup)
}
