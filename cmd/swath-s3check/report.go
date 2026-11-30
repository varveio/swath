// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"cmp"
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"net/http"
	"net/url"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// The report is for a store's engineers, who may never have heard of
// Swath: what ran and what it found, then, for each check that did not
// conform, its rule, what that costs a client, the exchange that shows
// it and how to send it again. It is made from the receipt alone, which
// the run has already scrubbed.
const (
	pageURL   = "https://swath.varve.io/docs/sources/s3-compatible"
	checksURL = "https://swath.varve.io/docs/sources/s3check"
	repoURL   = "https://github.com/varveio/swath"

	// detailBody is how much of a body the list of every exchange shows,
	// for an exchange no finding cites: the receipt has the rest.
	detailBody = 1024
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
		m.p("`swath-s3check` %s ran %d checks against %s (%s) on %s. %s.", code(rc.Version), len(rc.Results), code(rc.Endpoint),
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
	silents := 0
	for _, r := range results {
		n[r.Verdict]++
		if r.Verdict == deviates && r.Severity == silent {
			silents++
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
		if res.Verdict != conforms || len(res.Findings)+len(res.Refused) == 0 {
			continue
		}
		var why []string
		for _, f := range res.Findings {
			why = append(why, f.Text)
		}
		for _, k := range res.Refused {
			why = append(why, "refused fixture key: "+k)
		}
		notes = append(notes, fmt.Sprintf("- `%s`: %s\n", res.ID, mdText(strings.Join(why, "; "))))
	}
	if len(notes) > 0 {
		m.p("These conformed on what they could judge; what they could not is named:\n\n%s\n", strings.Join(notes, ""))
	}
	return odd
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
	m.exchanges(res)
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

// expectedLabel is where what S3 answers comes from: the documentation, or
// what AWS S3 does.
func expectedLabel(res *result, f *finding) string {
	switch {
	case f.Rule != "" && f.Doc != "", f.Rule == "" && res.Basis == documented:
		return "expected from the documentation"
	case f.Rule != "":
		return "what S3 does"
	case res.Basis == established:
		return "AWS S3 does this"
	}
	return "AWS S3 accepts this"
}

// exchangeRefs names exchanges by their number in the check's list, from 1.
func exchangeRefs(ev []int) string {
	var parts []string
	for i := 0; i < len(ev); {
		j := i
		for j+1 < len(ev) && ev[j+1] == ev[j]+1 {
			j++
		}
		if j > i {
			parts = append(parts, fmt.Sprintf("%d–%d", ev[i]+1, ev[j]+1))
		} else {
			parts = append(parts, strconv.Itoa(ev[i]+1))
		}
		i = j + 1
	}
	if len(ev) == 1 {
		return "exchange " + parts[0]
	}
	return "exchanges " + strings.Join(parts, ", ")
}

// evidence is what S3 answers above what the store answered, for the
// finding f: its entries or statuses where the check computed them, then
// each exchange that shows it, as sent and as answered, whole.
func (m *markdown) evidence(rc *receipt, res *result, f *finding) {
	m.p("### Evidence for the first finding\n\n")
	expected := res.Rule
	if f.Rule != "" {
		expected = f.Rule
	}
	m.p("Expected (%s): %s.\n\n", expectedLabel(res, f), mdText(expected))
	if f.Expected != nil || f.Actual != nil {
		m.p("%s", fenced(orNone(f.Expected)))
		m.p("Actual: %s\n\n%s", mdText(f.Text), fenced(orNone(f.Actual)))
	} else {
		m.p("Actual: %s\n\n", mdText(f.Text))
	}
	for _, i := range f.Exchanges {
		if i < 0 || i >= len(res.Exchanges) {
			continue
		}
		e := res.Exchanges[i]
		m.p("Exchange %d, the request as sent:\n\n%s", i+1, fenced(requestLines(rc, e)))
		m.p("The answer:\n\n%s", fenced(answerLines(e)))
	}
}

// orNone is lines, each made printable, or a line saying there are none.
func orNone(lines []string) []string {
	if len(lines) == 0 {
		return []string{"(none)"}
	}
	out := make([]string, len(lines))
	for i, l := range lines {
		out[i] = printable(l)
	}
	return out
}

// requestLines is an exchange's request as sent: method and URL, the
// recorded headers, and what it wrote.
func requestLines(rc *receipt, e exchange) []string {
	lines := []string{e.Method + " " + exchangeURL(rc, e)}
	for _, name := range requestHeaders {
		if v, ok := e.Headers[name]; ok {
			lines = append(lines, printable(name+": "+v))
		}
	}
	if e.RequestBody != "" {
		lines = append(lines, "", printable(e.RequestBody))
	}
	return lines
}

// answerLines is an exchange's answer: its status, the recorded headers,
// and its body whole, markup indented.
func answerLines(e exchange) []string {
	if e.Error != "" {
		return []string{printable("no answer: " + e.Error)}
	}
	lines := []string{strings.TrimSpace(fmt.Sprintf("%d %s", e.Status, http.StatusText(e.Status)))}
	for _, name := range responseHeaders {
		if v, ok := e.AnswerHeaders[name]; ok {
			lines = append(lines, printable(name+": "+v))
		}
	}
	if e.RequestID != "" {
		lines = append(lines, printable("X-Amz-Request-Id: "+e.RequestID))
	}
	body, note := bodyOf(e)
	if body != "" {
		lines = append(lines, "")
		for _, l := range indentXML(body) {
			lines = append(lines, printable(l))
		}
	}
	if e.Truncated {
		note += "(the receipt kept the first 64 KiB)"
	}
	if note != "" {
		lines = append(lines, "", note)
	}
	return lines
}

// bodyOf is an exchange's body as the store sent it, decoded from the
// receipt's base64 when it is not UTF-8 (printable escapes its invalid
// bytes), and a note saying so.
func bodyOf(e exchange) (string, string) {
	if b, err := base64.StdEncoding.DecodeString(e.Body); e.Base64 && err == nil {
		return string(b), "(the body is not UTF-8: its invalid bytes are written \\xNN) "
	}
	return e.Body, ""
}

// indentXML is a body as lines: each element that holds only text on one
// line, each other tag on its own, indented by depth. Only the whitespace
// between tags changes; every other byte the store sent is kept, in
// order, so a body that is not XML shows as sent. A body that is not
// markup is one line.
func indentXML(s string) []string {
	if !strings.HasPrefix(strings.TrimSpace(s), "<") {
		return []string{s}
	}
	var toks []string // tags and the text between them
	for s != "" {
		if s[0] == '<' {
			end := strings.IndexByte(s, '>')
			if end < 0 {
				toks = append(toks, s)
				break
			}
			toks = append(toks, s[:end+1])
			s = s[end+1:]
			continue
		}
		next := strings.IndexByte(s, '<')
		if next < 0 {
			next = len(s)
		}
		toks = append(toks, s[:next])
		s = s[next:]
	}
	kind := func(t string) byte { // '/' an end tag, '<' a start tag, '.' a tag that opens nothing, 't' text
		switch {
		case !strings.HasPrefix(t, "<") || !strings.HasSuffix(t, ">"):
			return 't'
		case strings.HasPrefix(t, "</"):
			return '/'
		case strings.HasPrefix(t, "<?"), strings.HasPrefix(t, "<!"), strings.HasSuffix(t, "/>"):
			return '.'
		}
		return '<'
	}
	var lines []string
	depth := 0
	emit := func(line string) { lines = append(lines, strings.Repeat("  ", depth)+line) }
	for i := 0; i < len(toks); i++ {
		t := toks[i]
		switch kind(t) {
		case '<':
			switch {
			case i+2 < len(toks) && kind(toks[i+1]) == 't' && kind(toks[i+2]) == '/':
				emit(t + toks[i+1] + toks[i+2])
				i += 2
			case i+1 < len(toks) && kind(toks[i+1]) == '/':
				emit(t + toks[i+1])
				i++
			default:
				emit(t)
				depth++
			}
		case '/':
			depth = max(0, depth-1)
			emit(t)
		case '.':
			emit(t)
		default:
			if strings.TrimSpace(t) != "" {
				emit(t)
			}
		}
	}
	return lines
}

// exchangeURL is the URL an exchange was sent to: the receipt's endpoint
// (its account labels masked, unless the run kept them), bucket and
// addressing, and the key and query as sent.
func exchangeURL(rc *receipt, e exchange) string {
	bucket := rc.Bucket
	if e.Versioned {
		bucket = rc.Versions
	}
	u, err := url.Parse(rc.Endpoint)
	if err != nil || u.Host == "" {
		u = &url.URL{Scheme: "https", Host: "ENDPOINT"} // a receipt that redacts the endpoint
	}
	host, p := u.Host, strings.TrimSuffix(u.EscapedPath(), "/")
	if rc.Config.VirtualHost {
		host = bucket + "." + host
	} else {
		p += "/" + escape(bucket, true)
	}
	if e.Key != "" || !rc.Config.VirtualHost {
		p += "/" + e.Key
	}
	s := u.Scheme + "://" + host + p
	if e.Query != "" {
		s += "?" + e.Query
	}
	return s
}

// fromAnswers are the query parameters whose values come from the store's
// earlier answers, and the shell variable a reproduction names each by.
var fromAnswers = [][2]string{{"continuation-token", "TOKEN"}, {"version-id-marker", "VERSION_ID"}}

// reproduce is how to send the finding's first request again: a run that
// plants the check's fixture and keeps it, the request as a curl command
// under that run's prefix, and the cleanup that removes the fixture.
func (m *markdown) reproduce(rc *receipt, res *result, f *finding) {
	m.p("### How to reproduce\n\n")
	i := slices.IndexFunc(f.Exchanges, func(i int) bool { return i >= 0 && i < len(res.Exchanges) })
	if i < 0 {
		m.p("Run the check alone: %s\n\n", code(cmdline(append(append([]string{"run"}, storeArgs(rc, res.Group == versionsGroup)...), "--only", res.ID)...)))
		return
	}
	e := res.Exchanges[f.Exchanges[i]]
	journal := res.ID + ".journal"
	run := append([]string{"run"}, storeArgs(rc, res.Group == versionsGroup)...)
	if res.ID == "order-random" && rc.Config.Seed != defaultSeed {
		run = append(run, "--seed", strconv.FormatUint(rc.Config.Seed, 10))
	}
	run = append(run, "--only", res.ID, "--keep", "--journal", journal)
	clean := append(append([]string{"cleanup"}, storeArgs(rc, res.Group == versionsGroup)...), journal)
	lines := []string{cmdline(run...), "ROOT='the prefix the run prints'"}
	var vars []string
	for _, p := range fromAnswers {
		if strings.Contains("&"+e.Query, "&"+p[0]+"=") {
			lines = append(lines, p[1]+"='the "+p[0]+" the page before this one answers, URL-encoded'")
			vars = append(vars, p[1])
		}
	}
	lines = append(lines, curl(rc, e), cmdline(clean...))
	m.p("Plant the check's fixture and keep it, send the request of exchange %d under the new run's prefix, then delete the fixture", f.Exchanges[i]+1)
	if len(vars) > 0 {
		m.p(" (%s: a value the store answered earlier in the check, which the new run's own listing gives)", strings.Join(vars, ", "))
	}
	m.p(":\n\n%s", fencedAs("sh", lines))
	if !rc.Config.Anonymous {
		m.p("With temporary credentials, add `-H \"x-amz-security-token: $AWS_SESSION_TOKEN\"` to the curl command.\n\n")
	}
	if strings.Contains(rc.Endpoint, "ACCOUNT") || rc.Endpoint == "redacted" {
		m.p("The receipt masks the endpoint's account labels: put them back.\n\n")
	}
}

// curl is the exchange's request as a curl command, signed with SigV4
// unless the run sent its requests unsigned, the run's prefix replaced by
// $ROOT and each value from an earlier answer by its variable.
func curl(rc *receipt, e exchange) string {
	u := exchangeURL(rc, e)
	// The prefix as a query value escapes its '/'; in the path it keeps it.
	u = strings.ReplaceAll(u, escape(rc.Prefix, false), "${ROOT//\\//%2F}")
	u = strings.ReplaceAll(u, escape(rc.Prefix, true), "${ROOT}")
	if before, query, ok := strings.Cut(u, "?"); ok {
		params := strings.Split(query, "&")
		for i, kv := range params {
			for _, p := range fromAnswers {
				if strings.HasPrefix(kv, p[0]+"=") {
					params[i] = p[0] + "=${" + p[1] + "}"
				}
			}
		}
		u = before + "?" + strings.Join(params, "&")
	}
	args := []string{"curl"}
	if !rc.Config.Anonymous {
		args = append(args, "--aws-sigv4", "aws:amz:"+rc.Region+":s3")
	}
	words := shellJoin(args)
	if !rc.Config.Anonymous {
		words += ` --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY"`
	}
	var rest []string
	if e.Method != http.MethodGet {
		rest = append(rest, "-X", e.Method)
	}
	for _, name := range requestHeaders {
		if v, ok := e.Headers[name]; ok {
			rest = append(rest, "-H", name+": "+v)
		}
	}
	if e.Method == http.MethodPut {
		rest = append(rest, "--data-binary", e.RequestBody)
	}
	if len(rest) > 0 {
		words += " " + shellJoin(rest)
	}
	return words + ` "` + u + `"`
}

// storeArgs are the options that say where the receipt's stores are and
// how to reach them, the versioned bucket with versions.
func storeArgs(rc *receipt, versions bool) []string {
	args := []string{"--endpoint", rc.Endpoint, "--region", rc.Region, "--bucket", rc.Bucket}
	if versions && rc.Versions != "" {
		args = append(args, "--versions-bucket", rc.Versions)
	}
	if rc.Config.VirtualHost {
		args = append(args, "--virtual-host")
	}
	if rc.Config.Anonymous {
		args = append(args, "--anonymous")
	}
	return args
}

// cmdline is swath-s3check run with args, quoted for the shell.
func cmdline(args ...string) string { return "swath-s3check " + shellJoin(args) }

// exchanges is every exchange of the check, one line each, folded where
// plain writes answered alike (a fixture being planted), inside a
// details block. An exchange a finding cites is shown whole; another's
// body is cut at detailBody bytes.
func (m *markdown) exchanges(res *result) {
	if len(res.Exchanges) == 0 {
		return
	}
	cited := map[int]bool{}
	for _, f := range res.Findings {
		for _, i := range f.Exchanges {
			cited[i] = true
		}
	}
	m.p("<details>\n<summary>Every exchange of the check (%d)</summary>\n\n%s</details>\n\n", len(res.Exchanges), fenced(exchangeLines(res.Exchanges, cited)))
}

// exchangeLines is one line an exchange, numbered from 1, a run of plain
// writes that answered alike and that no finding cites folded into one.
func exchangeLines(es []exchange, cited map[int]bool) []string {
	var out []string
	for i := 0; i < len(es); {
		e, n := es[i], 1
		plain := func(j int) bool {
			x := es[j]
			return x.Method == http.MethodPut && x.Query == "" && x.Body == "" && x.Error == "" && x.Status == e.Status && len(x.Headers) == 0 && !cited[j]
		}
		for plain(i) && i+n < len(es) && plain(i+n) {
			n++
		}
		if n > 1 {
			out = append(out, printable(fmt.Sprintf("%d–%d: %d x %s /%s ... /%s -> %d", i+1, i+n, n, e.Method, e.Key, es[i+n-1].Key, e.Status)))
			i += n
			continue
		}
		line := fmt.Sprintf("%d: %s /%s", i+1, e.Method, e.Key)
		if e.Query != "" {
			line += "?" + e.Query
		}
		for _, name := range requestHeaders {
			if v, ok := e.Headers[name]; ok {
				line += " [" + name + ": " + v + "]"
			}
		}
		body, note := bodyOf(e)
		if !cited[i] {
			body = excerpt(body, detailBody)
		}
		switch {
		case e.Error != "":
			line += " -> error: " + e.Error
		case body == "":
			line += fmt.Sprintf(" -> %d", e.Status)
		default:
			line += fmt.Sprintf(" -> %d: %s%s", e.Status, note, body)
		}
		if e.Truncated {
			line += " (the receipt kept the first 64 KiB)"
		}
		out = append(out, printable(line))
		i++
	}
	return out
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
	if c := rc.Config; c.Mode == "read-only" && c.Journal != "" {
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
	case c.Mode == "read-only" && c.Journal != "":
		args = []string{"fixture", "judge", "--journal", c.Journal} // it names the prefix and what was stored
	case c.Mode == "read-only":
		args = []string{"fixture", "judge", "--root", rc.Prefix} // the planted fixture is judged where it is
	case c.Mode == "plant-only":
		args = []string{"fixture", "plant"}
	}
	if dir := path.Dir(strings.TrimSuffix(rc.Prefix, "/")) + "/"; c.Mode != "read-only" && dir != "swath-s3check/" && dir != "./" {
		args = append(args, "--prefix", dir)
	}
	args = append(args, storeArgs(rc, true)...)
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
	return cmdline(args...)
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

// excerpt is at most n bytes of s, cut on a character boundary.
func excerpt(s string, n int) string {
	if len(s) <= n {
		return s
	}
	for n > 0 && !utf8.RuneStart(s[n]) {
		n--
	}
	return s[:n] + fmt.Sprintf(" ... (%d bytes)", len(s))
}

// printable is s with control characters and invalid UTF-8 bytes written
// as escapes, so a line stays one line and no byte the store sent acts on
// the reader's terminal.
func printable(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r < 0x20 || r == 0x7f || r == utf8.RuneError && size == 1:
			fmt.Fprintf(&b, `\x%02x`, s[i])
		case r >= 0x80 && r < 0xa0:
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	return b.String()
}

// mdText is prose for Markdown: its control characters shown, and the
// characters Markdown would read as markup taken literally.
func mdText(s string) string {
	return printable(strings.NewReplacer(`\`, `\\`, "`", "\\`", "*", `\*`, "_", `\_`, "[", `\[`, "]", `\]`,
		"<", `\<`, ">", `\>`, "|", `\|`).Replace(s))
}

// code is s as inline code.
func code(s string) string {
	s = printable(s)
	if !strings.Contains(s, "`") {
		return "`" + s + "`"
	}
	f := fence(s, "`")
	return f + " " + s + " " + f
}

// fenced is lines as a code block.
func fenced(lines []string) string { return fencedAs("", lines) }

// fencedAs is lines as a code block of language lang.
func fencedAs(lang string, lines []string) string {
	s := strings.Join(lines, "\n")
	f := fence(s, "```")
	return f + lang + "\n" + s + "\n" + f + "\n\n"
}

// fence is the shortest run of backticks, from f, that s does not hold:
// longer than any run in s, so s cannot end the span or block.
func fence(s, f string) string {
	for strings.Contains(s, f) {
		f += "`"
	}
	return f
}
