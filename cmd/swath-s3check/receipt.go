// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path/filepath"
	"strings"
	"time"
	"unicode/utf8"

	"github.com/varveio/swath/internal/buildinfo"
)

// bodyLimit is how much of a response body a receipt keeps.
const bodyLimit = 64 << 10

// exchange is one request and its answer, as the receipt keeps them: no
// request headers (they carry the signature), the body up to bodyLimit,
// base64 when it is not UTF-8.
type exchange struct {
	Method    string `json:"method"`
	Key       string `json:"key,omitempty"`   // percent-escaped as sent: a key is bytes, JSON is text
	Query     string `json:"query,omitempty"` // each parameter as sent, in the order the check gave them (signed, they are sent sorted by name)
	Status    int    `json:"status,omitempty"`
	RequestID string `json:"request_id,omitempty"`
	Body      string `json:"body,omitempty"`
	Base64    bool   `json:"base64,omitempty"`
	Truncated bool   `json:"truncated,omitempty"`
	Error     string `json:"error,omitempty"`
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
	e := exchange{Method: r.Method, Key: escape(redact.text(r.Key), true), Query: strings.Join(q, "&")}
	if err != nil {
		e.Error = redact.text(err.Error())
		return e
	}
	e.Status, e.RequestID = resp.Status, redact.text(resp.Header.Get("X-Amz-Request-Id"))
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

// receipt is one run: what was checked, where, and every exchange.
type receipt struct {
	Tool        string     `json:"tool"`
	Version     string     `json:"version"`
	Started     time.Time  `json:"started"`
	Endpoint    string     `json:"endpoint"` // scheme, host and path, or "redacted"
	Region      string     `json:"region"`
	Bucket      string     `json:"bucket"`
	Versions    string     `json:"versions_bucket,omitempty"`
	Prefix      string     `json:"prefix"`
	Config      *runConfig `json:"config,omitempty"` // nil in a receipt written before it was recorded
	Results     []*result  `json:"results"`
	Puts        int        `json:"puts"`
	Requests    int        `json:"requests"`
	Interrupted bool       `json:"interrupted,omitempty"` // the checks after the last result were not run
	Kept        bool       `json:"kept,omitempty"`        // -keep or -plant-only: no cleanup ran
	Leftovers   []string   `json:"leftovers,omitempty"`   // objects the cleanup could not delete
}

// runConfig is what repeating a run needs beyond its endpoint, buckets
// and checks.
type runConfig struct {
	Seed        uint64 `json:"seed"`
	VirtualHost bool   `json:"virtual_host,omitempty"`
	Anonymous   bool   `json:"anonymous,omitempty"`
	Mode        string `json:"mode,omitempty"` // "plant-only" or "read-only"; "" a full run
	// Journal is the -plant-only run's journal a -read-only run took the
	// stored fixture keys from, by file name: without it every fixture key
	// counts as stored.
	Journal string `json:"journal,omitempty"`
}

// tally sets the receipt's totals from its results.
func (r *receipt) tally() {
	r.Puts, r.Requests = 0, 0
	for _, res := range r.Results {
		r.Puts += res.Puts
		r.Requests += res.Requests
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

func (r *receipt) write(path string) error {
	b, err := json.MarshalIndent(r, "", "  ")
	if err != nil {
		return err
	}
	// Private (the scrubber is targeted, not a guarantee), even over an
	// existing file, whose mode os.WriteFile would keep: a new file, renamed.
	f, err := os.CreateTemp(filepath.Dir(path), "."+filepath.Base(path)+".*")
	if err != nil {
		return err
	}
	defer os.Remove(f.Name()) // gone once renamed; left only on failure
	if _, err := f.Write(append(b, '\n')); err != nil {
		f.Close()
		return err
	}
	if err := f.Close(); err != nil {
		return err
	}
	return os.Rename(f.Name(), path)
}

// summary prints the table: one line a check, then the totals and, when
// a check does not conform, what its verdicts mean. With verbose, each
// check that does not conform is followed by its rule, every finding and
// refusal, and where it has been seen before.
func (r *receipt) summary(w io.Writer, verbose bool) {
	odd := false
	for _, res := range r.Results {
		line := fmt.Sprintf("%-24s %-9s", res.ID, res.Verdict)
		switch {
		case len(res.Findings) > 0:
			line += fmt.Sprintf(" %-6s %s", res.Severity, res.Findings[0])
			if n := len(res.Findings); n > 1 && !verbose {
				line += fmt.Sprintf(" (+%d more)", n-1)
			}
			if res.Error != "" { // it could not finish: say why
				line += "; then: " + res.Error
			}
		case res.Error != "":
			line += "        " + res.Error
		}
		if len(res.Refused) > 0 && !verbose {
			line += fmt.Sprintf(" [%d fixture keys refused]", len(res.Refused))
		}
		fmt.Fprintln(w, line)
		if res.Verdict == conforms {
			continue
		}
		odd = odd || res.Verdict != skipped && res.Verdict != planted // these explain themselves
		if verbose {
			fmt.Fprintf(w, "    rule (%s): %s\n", res.Basis, res.Rule)
			for _, f := range res.Findings[min(1, len(res.Findings)):] {
				fmt.Fprintf(w, "    also: %s\n", f)
			}
			for _, k := range res.Refused {
				fmt.Fprintf(w, "    refused: %s\n", k)
			}
			if res.Seen != "" && res.Seen != "-" {
				fmt.Fprintf(w, "    seen before: %s\n", res.Seen)
			}
		}
	}
	fmt.Fprintf(w, "%d checks; %d PUTs, %d requests\n", len(r.Results), r.Puts, r.Requests)
	if odd {
		fmt.Fprint(w, legend)
		if !verbose {
			fmt.Fprintln(w, "-v shows each check's rule and every finding; -receipt keeps every request and answer.")
		}
	}
}

// legend is what the verdicts and severities mean.
const legend = `deviates: breaks a rule AWS documents. silent: a client that follows S3's rules gets wrong output
  and cannot tell; stop: it gets an answer it can detect and stop on; minor: harmless to a listing.
differs: unlike AWS, where AWS promises nothing. skipped: not run (the store refuses keys it needs,
  or the run lacks what it needs). error: could not be judged.
`
