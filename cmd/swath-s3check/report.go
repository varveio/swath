// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"cmp"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
)

// The report is for a store's engineers, who may never have heard of
// Swath: what ran and what it found, then, for each check that did not
// conform, its rule, what that costs a client, the exchange that shows
// it and how to send it again. It is made from the receipt alone, which
// the run has already scrubbed.
const (
	// Pages of the website (buildinfo.Homepage; TestVersion holds them to it).
	pageURL   = "https://varve.io/swath/docs/sources/s3-compatible"
	checksURL = "https://varve.io/swath/docs/reference/s3check#the-checks"
	repoURL   = "https://github.com/varveio/swath"

	// shownFindings is how many findings a check's section lists, worst
	// first: a store can break one rule on every key of a listing.
	shownFindings = 20
)

// readReceipt reads the receipt at file, refusing a file that is not one
// this build reads.
func readReceipt(file string) (*receipt, error) {
	b, err := os.ReadFile(file)
	if err != nil {
		return nil, err
	}
	var r receipt
	if err := json.Unmarshal(b, &r); err != nil {
		return nil, fmt.Errorf("%s: %w", file, err)
	}
	switch {
	case r.Schema != receiptSchema:
		return nil, fmt.Errorf("%s: not a receipt this build of swath-s3check reads: its schema is %d, this build's %d", file, r.Schema, receiptSchema)
	case len(r.Results) == 0 && r.Completed:
		return nil, fmt.Errorf("%s: not a receipt: a completed run with no results", file)
	case slices.Contains(r.Results, nil):
		return nil, fmt.Errorf("%s: not a receipt: a result is null", file)
	}
	return &r, nil
}

// markdown writes a report, keeping the first write that failed; the
// rest are not tried.
type markdown struct {
	w   io.Writer
	err error
}

func (m *markdown) p(format string, args ...any) {
	if m.err == nil {
		_, m.err = fmt.Fprintf(m.w, format, args...)
	}
}

// report renders the receipt at file as Markdown on w.
func report(w io.Writer, file string) error {
	rc, err := readReceipt(file)
	if err != nil {
		return err
	}
	m := &markdown{w: w}
	m.headline(rc)
	odd := m.summary(rc)
	for _, res := range odd {
		m.section(rc, res)
	}
	m.run(rc)
	m.about()
	return m.err
}

// headline is the title and at most three sentences: what ran against
// what and when, what it found, and how the run ended when that was not
// as planned.
func (m *markdown) headline(rc *receipt) {
	title := code(rc.Endpoint)
	if rc.Target != "" {
		title = mdText(rc.Target)
	}
	m.p("# S3 listing conformance of %s\n\n", title)
	buckets := "bucket " + code(rc.Bucket)
	if rc.Versions != "" {
		buckets += ", versioned bucket " + code(rc.Versions)
	}
	when := rc.Started.UTC().Format("2006-01-02 15:04 UTC")
	var ended []string
	switch {
	case len(rc.Results) == 0:
		m.p("`swath-s3check` %s was run against %s (%s) on %s and judged no check: %s.", code(rc.Version), code(rc.Endpoint),
			buckets, when, mdText(cmp.Or(rc.Stopped, "no reason recorded")))
	default:
		m.p("`swath-s3check` %s ran %s against %s (%s) on %s. %s.", code(rc.Version), plural(len(rc.Results), "check", "checks"), code(rc.Endpoint),
			buckets, when, headlineCounts(rc.Results))
		if !rc.Completed {
			ended = append(ended, "the run did not complete ("+mdText(cmp.Or(rc.Stopped, "no reason recorded"))+")")
		}
	}
	switch rc.Cleanup.State {
	case cleanupLeft:
		ended = append(ended, fmt.Sprintf("the cleanup could not show %s deleted, which the store may still hold (see [The run](#the-run))", plural(len(rc.Cleanup.Left), "object", "objects")))
	case cleanupNotRun:
		ended = append(ended, "the cleanup did not run, so the store may still hold everything the run wrote (see [The run](#the-run))")
	}
	if len(ended) > 0 {
		s := strings.Join(ended, "; ")
		m.p(" %s%s.", strings.ToUpper(s[:1]), s[1:])
	}
	m.p("\n\n")
}

// headlineCounts is what the results found: deviations first, the silent
// ones among them, then differences, then what was not judged, then how
// many conform.
func headlineCounts(results []*result) string {
	n := map[verdict]int{}
	silents, unjudged := 0, 0
	for _, r := range results {
		n[r.Verdict]++
		if r.Verdict == deviates && r.Severity == silent {
			silents++
		}
		for _, f := range r.Findings {
			if r.unjudgedListing(f) {
				unjudged++
			}
		}
	}
	var parts []string
	switch d := n[deviates]; {
	case d == 0:
		parts = append(parts, "no deviations")
	case silents > 0:
		parts = append(parts, plural(d, "deviation", "deviations")+fmt.Sprintf(", %d of them silent", silents))
	default:
		parts = append(parts, plural(d, "deviation", "deviations"))
	}
	if k := n[differs]; k > 0 {
		parts = append(parts, plural(k, "difference", "differences"))
	}
	if k := n[skipped]; k > 0 {
		parts = append(parts, fmt.Sprintf("%d skipped", k))
	}
	if unjudged > 0 {
		parts = append(parts, plural(unjudged, "listing", "listings")+" not judged (a server error while the check's prefix listed)")
	}
	if k := n[planted]; k > 0 {
		parts = append(parts, fmt.Sprintf("%d planted, not yet judged", k))
	}
	if k := n[failed]; k > 0 {
		parts = append(parts, fmt.Sprintf("%d could not be judged (error)", k))
	}
	parts = append(parts, fmt.Sprintf("%d of %d checks conform", n[conforms], len(results)))
	s := strings.Join(parts, "; ")
	return strings.ToUpper(s[:1]) + s[1:]
}

// summary is the table of the checks that do not conform, worst first,
// then one line for each kind of check that has no verdict, and the checks
// that conformed on what they could judge. It returns the checks of the
// table, in its order.
func (m *markdown) summary(rc *receipt) []*result {
	var odd []*result
	for _, res := range rc.Results {
		if res.Verdict == deviates || res.Verdict == differs {
			odd = append(odd, res)
		}
	}
	worst := func(r *result) int {
		if r.Verdict == differs {
			return 0
		}
		return rank(r.Severity)
	}
	slices.SortStableFunc(odd, func(a, b *result) int { return worst(b) - worst(a) })
	m.p("## Summary\n\n")
	if len(rc.Results) == 0 {
		m.p("No check ran.\n\n")
		return nil
	}
	if len(odd) > 0 {
		m.p("| Check | Verdict | Impact | First finding |\n|---|---|---|---|\n")
		for _, res := range odd {
			lead := res.lead()
			m.p("| [`%s`](#%s) | %s | %s | %s |\n", res.ID, res.ID, verdictOf(res), mdText(lead.Impact), mdText(lead.Text))
		}
		m.p("\n")
	} else {
		m.p("Every check that was judged conforms.\n\n")
	}
	for _, v := range []struct {
		label string
		is    func(r *result) bool
	}{
		{"Skipped, as the store refused fixture keys or its answers judged nothing", func(r *result) bool { return r.Verdict == skipped && r.SkippedBy == skippedByStore }},
		{"Skipped, as the run lacked what the check needs", func(r *result) bool { return r.Verdict == skipped && r.SkippedBy != skippedByStore }},
		{"Planted, not yet judged", func(r *result) bool { return r.Verdict == planted }},
		{"Could not be judged (an error, which says nothing of the store)", func(r *result) bool { return r.Verdict == failed }},
	} {
		if line := byReason(rc.Results, v.is); line != "" {
			m.p("%s: %s.\n\n", v.label, line)
		}
	}
	var notes []string
	for _, res := range rc.Results {
		if res.Verdict != conforms && res.Verdict != skipped || len(res.Findings)+len(res.Refused) == 0 {
			continue
		}
		var why []string
		for _, f := range res.Findings {
			why = append(why, kindOf(f.Severity)+": "+f.Text+citing(res, f))
		}
		for _, k := range res.Refused {
			why = append(why, "refused fixture key: "+k)
		}
		notes = append(notes, fmt.Sprintf("- `%s`: %s\n", res.ID, mdText(strings.Join(why, "; "))))
	}
	if len(notes) > 0 {
		m.p("What these checks could not judge, or found beside their verdict:\n\n%s\n", strings.Join(notes, ""))
	}
	return odd
}

// citing is the exchanges f cites, the first on one line, as a note in
// the summary names them.
func citing(res *result, f finding) string {
	if len(f.Exchanges) == 0 || f.Exchanges[0] >= len(res.Exchanges) {
		return ""
	}
	return " (" + exchangeRefs(f.Exchanges) + ": " + exchangeLine(res.Exchanges[f.Exchanges[0]]) + ")"
}

// plural is k of a thing, its noun one or many.
func plural(k int, one, many string) string {
	if k == 1 {
		return "1 " + one
	}
	return strconv.Itoa(k) + " " + many
}

// byReason is the results that is picks, as one line: their ids, grouped by
// the reason each gives, in the order the reasons first appear.
func byReason(results []*result, is func(*result) bool) string {
	var reasons []string
	ids := map[string][]string{}
	for _, r := range results {
		if !is(r) {
			continue
		}
		if _, ok := ids[r.Error]; !ok {
			reasons = append(reasons, r.Error)
		}
		ids[r.Error] = append(ids[r.Error], "`"+r.ID+"`")
	}
	parts := make([]string, len(reasons))
	for i, why := range reasons {
		parts[i] = strings.Join(ids[why], ", ")
		if why != "" {
			parts[i] += " (" + mdText(why) + ")"
		}
	}
	return strings.Join(parts, "; ")
}

// section is a check that does not conform: its rule and basis, the
// impact, every finding, the evidence for the first, how to send its
// request again, and every exchange.
func (m *markdown) section(rc *receipt, res *result) {
	lead := res.lead()
	m.p("## %s\n\n", res.ID)
	m.p("Rule: %s.\n\nBasis: %s.\n\nImpact: %s\n\n", mdText(res.Rule), basisOf(res.Basis, res.Doc), mdText(lead.Impact))
	findings := slices.Clone(res.Findings)
	order := func(f finding) int {
		switch f.Severity {
		case difference:
			return 0
		case remark:
			return -1
		}
		return rank(f.Severity)
	}
	slices.SortStableFunc(findings, func(a, b finding) int { return order(b) - order(a) })
	m.p("Findings, worst first:\n\n")
	for i, f := range findings {
		if i == shownFindings && len(findings) > shownFindings+1 {
			m.p("%d. … and %d more findings; the receipt holds every one.\n", i+1, len(findings)-i)
			break
		}
		m.p("%d. %s: %s", i+1, findingKind(f), mdText(f.Text))
		if f.Rule != "" {
			m.p(" This breaks a rule %s: %s.", ruleSource(f.Doc), mdText(f.Rule))
		}
		if f.Impact != "" && f.Impact != lead.Impact {
			m.p(" %s", mdText(f.Impact))
		}
		if len(f.Exchanges) > 0 {
			m.p(" (%s)", exchangeRefs(f.Exchanges))
		}
		m.p("\n")
	}
	m.p("\n")
	if len(res.Refused) > 0 {
		m.p("Fixture keys the store refused: %s.\n\n", mdText(strings.Join(res.Refused, "; ")))
	}
	if res.Error != "" {
		m.p("The check then could not finish: %s\n\n", mdText(res.Error))
	}
	m.evidence(rc, res, lead)
	m.reproduce(rc, res, lead)
	m.exchanges(res, lead)
}

// findingKind is how a finding reads in a list: its verdict and severity.
func findingKind(f finding) string { return "**" + kindOf(f.Severity) + "**" }

// basisOf is why S3 is held to a rule, with the page that states it.
func basisOf(b basis, doc string) string {
	switch b {
	case documented:
		return basisText[b] + ", on " + docLink(doc)
	case established:
		return basisText[b] + " (a finding that breaks a documented rule names that rule)"
	}
	return basisText[b]
}

// ruleSource is where a rule a finding breaks is stated.
func ruleSource(doc string) string {
	if doc == "" {
		return "of every S3 request"
	}
	return "documented on " + docLink(doc)
}

// docLink is an AWS page as a Markdown link.
func docLink(doc string) string {
	return "[" + cmp.Or(docTitles[doc], doc) + "](" + doc + ")"
}

// connection is where the receipt's stores are and how they were
// reached, the versioned bucket with versions. A CA bundle or unverified
// TLS is the reader's to add: the receipt does not record them.
func (rc *receipt) connection(versions bool) connection {
	c := connection{endpoint: rc.Endpoint, region: rc.Region, bucket: rc.Bucket, virtualHost: rc.Config.VirtualHost, anonymous: rc.Config.Anonymous}
	if versions {
		c.versions = rc.Versions
	}
	return c
}

// run is the run's particulars, the verdicts' legend, what a pass means
// and the command that repeats the run.
func (m *markdown) run(rc *receipt) {
	m.p("## The run\n\n")
	m.p("- Date: %s\n", rc.Started.UTC().Format("2006-01-02 15:04 UTC"))
	m.p("- Tool: %s %s\n", rc.Tool, code(rc.Version))
	if rc.Target != "" {
		m.p("- Target: %s\n", mdText(rc.Target))
	}
	m.p("- Endpoint: %s, region %s\n", code(rc.Endpoint), code(rc.Region))
	m.p("- Bucket: %s", code(rc.Bucket))
	if rc.Versions != "" {
		m.p("; versioned bucket: %s", code(rc.Versions))
	}
	m.p("\n- Prefix: %s\n", code(rc.Prefix))
	m.p("- Selection: %s; timeout %s\n", selectionOf(rc.Config), code(rc.Config.Timeout))
	m.p("- Checks: %s\n", tallyVerdicts(rc.Results))
	m.p("- Requests: %s\n", rc.Requests)
	if rc.Completed {
		m.p("- Completed: every check selected ran\n")
	} else {
		m.p("- Completed: no, %s\n", mdText(cmp.Or(rc.Stopped, "no reason recorded")))
	}
	switch rc.Cleanup.State {
	case cleanupLeft:
		left := make([]string, len(rc.Cleanup.Left))
		for i, l := range rc.Cleanup.Left {
			left[i] = printable(l)
		}
		m.p("- Cleanup: could not show these deleted; the store may still hold them:\n\n%s", fenced(left))
	case cleanupKept:
		m.p("- Cleanup: none; the run kept what it wrote\n")
	case wroteNothing:
		m.p("- Cleanup: none; the run wrote nothing\n")
	case cleanupNotRun:
		m.p("- Cleanup: did not run (%s); the store may still hold everything the run wrote, and the cleanup command finishes it\n",
			mdText(strings.Join(rc.Cleanup.Left, "; ")))
	default:
		m.p("- Cleanup: deleted everything the run wrote\n")
	}
	var ok []string // a check that conformed on what it could judge is named in the summary instead
	for _, res := range rc.Results {
		if res.Verdict == conforms && len(res.Findings)+len(res.Refused) == 0 {
			ok = append(ok, "`"+res.ID+"`")
		}
	}
	if len(ok) > 0 {
		m.p("- Conform: %s\n", strings.Join(ok, ", "))
	}
	m.p("\nVerdicts:\n\n")
	for _, l := range legend {
		indent := ""
		if l.sub {
			indent = "  "
		}
		m.p("%s- **%s**: %s\n", indent, l.term, l.meaning)
	}
	m.p("\nA pass covers only the checks completed on this endpoint, configuration and date. " +
		"It says nothing of other endpoints, regions or bucket settings, or of the S3 API beyond listing " +
		"and the few writes the checks make; a skipped check covers nothing.\n\n")
	if rc.Config.Anonymous {
		m.p("To repeat the run (it sent its requests unsigned):\n\n")
	} else {
		m.p("To repeat the run, with the AWS credential chain (environment or shared files) holding keys for the buckets:\n\n")
	}
	m.p("%s", fencedAs("sh", []string{repeat(rc)}))
	if strings.Contains(rc.Endpoint, "ACCOUNT") || rc.Endpoint == "redacted" {
		m.p("The receipt masks the endpoint's account labels: put them back.\n\n")
	}
	if c := rc.Config; c.Mode == modeJudge && c.Journal != "" {
		m.p("The run judged the fixture that a `fixture plant` run's journal, %s, records as stored, and needs that journal: "+
			"without it every fixture key counts as stored, and the verdicts can differ.\n\n", code(c.Journal))
	}
}

// selectionOf is the run's selection of checks, as given.
func selectionOf(c runConfig) string {
	var parts []string
	if len(c.Only) > 0 {
		parts = append(parts, "only "+code(strings.Join(c.Only, ",")))
	}
	if len(c.Skip) > 0 {
		parts = append(parts, "skipping "+code(strings.Join(c.Skip, ",")))
	}
	switch {
	case c.Costly:
		parts = append(parts, "the costly checks included")
	case len(c.Only) == 0:
		parts = append(parts, "the costly checks left out")
	}
	return strings.Join(parts, ", ")
}

// repeat is the command that runs the receipt's checks again on its
// endpoint and buckets, under a fresh prefix of the same folder.
func repeat(rc *receipt) string {
	c := rc.Config
	args := []string{"run"}
	switch {
	case c.Mode == modeJudge && c.Journal != "":
		args = []string{"fixture", "judge", "--journal", c.Journal} // it names the prefix and what was stored
	case c.Mode == modeJudge:
		args = []string{"fixture", "judge", "--root", rc.Prefix} // the planted fixture is judged where it is
	case c.Mode == modePlant:
		args = []string{"fixture", "plant"}
	}
	if dir := path.Dir(strings.TrimSuffix(rc.Prefix, "/")) + "/"; c.Mode != modeJudge && dir != "swath-s3check/" && dir != "./" {
		args = append(args, "--prefix", dir)
	}
	args = append(args, rc.connection(true).args()...)
	if rc.Target != "" {
		args = append(args, "--target", rc.Target)
	}
	if c.Seed != defaultSeed {
		args = append(args, "--seed", strconv.FormatUint(c.Seed, 10))
	}
	if len(c.Only) > 0 {
		args = append(args, "--only", strings.Join(c.Only, ","))
	}
	if len(c.Skip) > 0 {
		args = append(args, "--skip", strings.Join(c.Skip, ","))
	}
	if c.Costly {
		args = append(args, "--costly")
	}
	if c.Timeout != "" {
		args = append(args, "--timeout", c.Timeout)
	}
	return commandLine(name, args...)
}

// about is what Swath and the checker are, and how to dispute a finding
// or send a correction.
func (m *markdown) about() {
	m.p("## About\n\n")
	m.p("[Swath](%s) is an open-source command-line tool that lists and inventories large object stores. "+
		"It lists a bucket in parallel, each range from its own `start-after`, so it relies on the order and bounds S3 documents for listing.\n\n", repoURL)
	m.p("`swath-s3check` checks an S3 endpoint's listing against AWS's documentation and AWS S3's behavior; "+
		"what each check asks is at %s. Uses no Swath listing code; maintained by Swath's authors. "+
		"Results for other stores are published at %s.\n\n", checksURL, pageURL)
	m.p("To dispute a finding, run the check against AWS S3, the control "+
		"(`swath-s3check run --endpoint https://s3.us-east-1.amazonaws.com --region us-east-1 --virtual-host --bucket BUCKET --only CHECK`): "+
		"if AWS S3 answers as this store does, the check is wrong. To dispute a finding or send a correction, "+
		"open an issue at %s/issues with the receipt, and AWS S3's if you ran it.\n", repoURL)
}

// tallyVerdicts is how many results have each verdict, conforming first,
// the verdicts no result has left out.
func tallyVerdicts(results []*result) string {
	n := map[verdict]int{}
	for _, r := range results {
		n[r.Verdict]++
	}
	var parts []string
	for _, v := range verdicts {
		if n[v] > 0 {
			parts = append(parts, fmt.Sprintf("%s %d", v, n[v]))
		}
	}
	return strings.Join(parts, ", ")
}

func verdictOf(res *result) string {
	return strings.TrimSpace(string(res.Verdict) + " " + string(res.Severity))
}
