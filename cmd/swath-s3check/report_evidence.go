// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/base64"
	"fmt"
	"html"
	"net/http"
	"net/url"
	"regexp"
	"slices"
	"strconv"
	"strings"
)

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

// The evidence's bounds: what is longer shows only what bears on the
// finding, and says that the receipt holds the rest.
const (
	shownEntries   = 12 // a list of expected or actual entries shown whole
	entryContext   = 3  // entries kept on each side of where two lists first differ
	shownLines     = 60 // an answer shown whole, in lines after its markup is indented
	shownEntryRuns = 2  // a long answer's first entries kept, besides those the finding names
	shownExchanges = 3  // the exchanges a finding cites shown in its evidence
)

// evidence is what S3 answers above what the store answered, for the
// finding f: its entries or statuses where the check computed them, then
// the exchanges that show it, as sent and as answered. A long list or
// answer shows where it differs and the entries f names, with their
// neighbors; the receipt holds every entry.
func (m *markdown) evidence(rc *receipt, res *result, f *finding) {
	m.p("### Evidence for the first finding\n\n")
	expected := res.Rule
	if f.Rule != "" {
		expected = f.Rule
	}
	focus := focusOf(rc, res, f)
	m.p("Expected (%s): %s.\n\n", expectedLabel(res, f), mdText(expected))
	if f.Expected != nil || f.Actual != nil {
		exp, act, cut := focus.lists(f.Expected, f.Actual)
		if cut {
			m.p("The lists hold %s expected and %s listed; shown are where they first differ and the entries the finding names, with their neighbors (the receipt holds them all).\n\n",
				plural(len(f.Expected), "entry", "entries"), plural(len(f.Actual), "entry", "entries"))
		}
		m.p("%s", fenced(orNone(exp)))
		m.p("Actual: %s\n\n%s", mdText(f.Text), fenced(orNone(act)))
	} else {
		m.p("Actual: %s\n\n", mdText(f.Text))
	}
	shown := focus.exchanges(res, f.Exchanges, f.Expected)
	if len(shown) < len(f.Exchanges) {
		m.p("The finding cites %s; shown are those whose answers hold the entries it names (every one is listed under the check's exchanges below).\n\n", exchangeRefs(f.Exchanges))
	}
	for _, i := range shown {
		e := res.Exchanges[i]
		m.p("Exchange %d, the request as sent:\n\n%s", i+1, fenced(requestLines(rc, e)))
		m.p("The answer:\n\n%s", fenced(answerLines(e, focus)))
	}
}

// focus is what a finding names: the entries it quotes, relative to its
// check's prefix, each a whole entry or, cut short as quoteKey cuts a long
// key, its first bytes.
type focus struct {
	prefix string // the check's prefix, under which a listing's keys are
	names  []string
	starts []bool // names[i] is the first bytes of an entry
}

// quoted is a Go-quoted string in a finding's text.
var quoted = regexp.MustCompile(`"(?:[^"\\]|\\.)*"(…)?`)

// focusOf is what f names, in res's check.
func focusOf(rc *receipt, res *result, f *finding) *focus {
	fc := &focus{prefix: rc.Prefix + res.ID + "/"}
	for _, m := range quoted.FindAllStringSubmatch(f.Text, -1) {
		q := strings.TrimSuffix(m[0], m[1])
		if name, err := strconv.Unquote(q); err == nil && name != "" {
			fc.names = append(fc.names, name)
			fc.starts = append(fc.starts, m[1] != "")
		}
	}
	return fc
}

// neighbors is a focus on the entries of expected next to those fc names
// that are not named themselves.
func (fc *focus) neighbors(expected []string) *focus {
	nb := &focus{prefix: fc.prefix}
	for i, e := range expected {
		if !fc.named(e) {
			continue
		}
		for _, j := range []int{i - 1, i + 1} {
			if j >= 0 && j < len(expected) && !fc.named(expected[j]) {
				nb.names, nb.starts = append(nb.names, expected[j]), append(nb.starts, false)
			}
		}
	}
	return nb
}

// named reports whether entry is one fc names.
func (fc *focus) named(entry string) bool {
	for i, n := range fc.names {
		if entry == n || fc.starts[i] && strings.HasPrefix(entry, n) {
			return true
		}
	}
	return false
}

// lists is expected and actual as the evidence shows them: whole when both
// are short; else, in each, the entries around where they first differ
// and those fc names with a neighbor on each side, a line "… N entries …"
// at each cut. cut reports whether anything was left out.
func (fc *focus) lists(expected, actual []string) (exp, act []string, cut bool) {
	if len(expected) <= shownEntries && len(actual) <= shownEntries {
		return expected, actual, false
	}
	first := 0
	for first < min(len(expected), len(actual)) && expected[first] == actual[first] {
		first++
	}
	window := func(list []string) []string {
		keep := map[int]bool{}
		for i := max(0, first-entryContext); i < min(len(list), first+entryContext+1); i++ {
			keep[i] = true
		}
		for i, e := range list {
			if fc.named(e) {
				keep[i-1], keep[i], keep[i+1] = true, true, true
			}
		}
		return elide(len(list), keep, func(i int) []string { return []string{list[i]} }, "entry", "entries")
	}
	return window(expected), window(actual), true
}

// elide is the n items kept says, each as its lines, a line "… N lines
// omitted …" (one, many) for each run of items left out.
func elide(n int, kept map[int]bool, lines func(i int) []string, one, many string) []string {
	var out []string
	for i := 0; i < n; {
		if kept[i] {
			out = append(out, lines(i)...)
			i++
			continue
		}
		j := i
		count := 0
		for j < n && !kept[j] {
			count += len(lines(j))
			j++
		}
		out = append(out, "… "+plural(count, one, many)+" omitted …")
		i = j
	}
	return out
}

// exchanges is which of the exchanges a finding cites its evidence shows:
// every one, up to shownExchanges; of more, those whose answers hold an
// entry the finding names (up to shownExchanges), else, for entries
// missing from every answer, those that hold their expected neighbors,
// else the first.
func (fc *focus) exchanges(res *result, cited []int, expected []string) []int {
	var valid []int
	for _, i := range cited {
		if i >= 0 && i < len(res.Exchanges) {
			valid = append(valid, i)
		}
	}
	if len(valid) <= shownExchanges {
		return valid
	}
	holding := func(fc *focus) []int {
		var shown []int
		for _, i := range valid {
			if len(shown) < shownExchanges && slices.ContainsFunc(fc.entries(indentXML(bodyText(res.Exchanges[i]))), func(b entryBlock) bool { return b.named }) {
				shown = append(shown, i)
			}
		}
		return shown
	}
	shown := holding(fc)
	if len(shown) == 0 { // entries missing from every answer: the answers that hold their neighbors
		shown = holding(fc.neighbors(expected))
	}
	if len(shown) == 0 {
		shown = valid[:1]
	}
	return shown
}

// entryBlock is one child of a listing's root, its lines from first to
// last; an entry (an object, a common prefix, a version or a delete
// marker) is named when the finding names its key.
type entryBlock struct {
	first, last int
	entry       bool
	named       bool
}

// entryTags are the children of a listing that are its entries.
var entryTags = []string{"<Contents>", "<CommonPrefixes>", "<Version>", "<DeleteMarker>"}

// entries is the children of the root of the indented body lines, in
// order: never a cut inside one.
func (fc *focus) entries(lines []string) []entryBlock {
	var blocks []entryBlock
	for i := 0; i < len(lines); i++ {
		l := lines[i]
		if !strings.HasPrefix(l, "  <") || strings.HasPrefix(l, "   ") || strings.HasPrefix(l, "  </") {
			continue
		}
		b := entryBlock{first: i, last: i, entry: slices.Contains(entryTags, l[2:])}
		if !strings.Contains(l, "</") && !strings.HasSuffix(l, "/>") {
			for b.last < len(lines)-1 && !strings.HasPrefix(lines[b.last], "  </") {
				b.last++
			}
		}
		if b.entry {
			b.named = slices.ContainsFunc(fc.spellings(l[2:], lines[b.first:b.last+1]), fc.named)
		}
		blocks = append(blocks, b)
		i = b.last
	}
	return blocks
}

// spellings are the ways a finding can name the entry of the given tag
// whose lines these are: its key or prefix relative to the check's prefix
// and, for a version or a delete marker, that key quoted with its version
// id, as the versions checks write them.
func (fc *focus) spellings(tag string, lines []string) []string {
	value := func(name string) string {
		for _, l := range lines {
			if v, ok := strings.CutPrefix(strings.TrimSpace(l), "<"+name+">"); ok {
				v, _ = strings.CutSuffix(v, "</"+name+">")
				return html.UnescapeString(v)
			}
		}
		return ""
	}
	rel := fc.relative(value(map[bool]string{true: "Prefix", false: "Key"}[tag == "<CommonPrefixes>"]))
	out := []string{rel}
	if id := value("VersionId"); id != "" {
		v := fmt.Sprintf("%q %s", rel, id)
		if tag == "<DeleteMarker>" {
			v += " (marker)"
		}
		out = append(out, v)
	}
	return out
}

// relative is a listed key or prefix relative to the check's prefix,
// decoded when the store encoded it.
func (fc *focus) relative(v string) string {
	if d, err := url.QueryUnescape(v); err == nil && strings.HasPrefix(d, fc.prefix) {
		v = d
	}
	return strings.TrimPrefix(v, fc.prefix)
}

// body is an answer's indented lines as the evidence shows them: whole
// when short; else the lines outside its entries (how the store read the
// request: the prefix, the bound, max-keys, the encoding; and how it ends:
// truncated or not, the token or markers, the count), its first entries,
// and the entries the finding names with a neighbor on each side, a line
// "… N lines omitted …" at each cut. A cut never falls inside an element.
func (fc *focus) body(lines []string) []string {
	if fc == nil || len(lines) <= shownLines {
		return lines
	}
	blocks := fc.entries(lines)
	keep := map[int]bool{}
	seen := 0
	for i, b := range blocks {
		switch {
		case !b.entry:
			keep[i] = true
		case seen < shownEntryRuns:
			keep[i] = true
		}
		if b.entry {
			seen++
		}
		if b.named {
			keep[i-1], keep[i], keep[i+1] = true, true, true
		}
	}
	if len(blocks) == 0 {
		return lines
	}
	out := slices.Clone(lines[:blocks[0].first])
	out = append(out, elide(len(blocks), keep, func(i int) []string { return lines[blocks[i].first : blocks[i].last+1] }, "line", "lines")...)
	return append(out, lines[blocks[len(blocks)-1].last+1:]...)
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
// and its body, markup indented, as fc shows it (whole when fc is nil).
func answerLines(e exchange, fc *focus) []string {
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
		for _, l := range fc.body(indentXML(body)) {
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

// bodyText is an exchange's body as the store sent it.
func bodyText(e exchange) string {
	body, _ := bodyOf(e)
	return body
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
		m.p("Run the check alone: %s\n\n", code(commandLine(name, append(append([]string{"run"}, rc.connection(res.Group == versionsGroup).args()...), "--only", res.ID)...)))
		return
	}
	e := res.Exchanges[f.Exchanges[i]]
	journal := res.ID + ".journal"
	stores := rc.connection(res.Group == versionsGroup).args()
	run := append([]string{"run"}, stores...)
	if res.ID == "order-random" && rc.Config.Seed != defaultSeed {
		run = append(run, "--seed", strconv.FormatUint(rc.Config.Seed, 10))
	}
	run = append(run, "--only", res.ID, "--keep", "--journal", journal)
	clean := append(append([]string{"cleanup"}, stores...), argument(journal)...)
	lines := []string{commandLine(name, run...), "ROOT='the prefix the run prints'"}
	var vars []string
	for _, p := range fromAnswers {
		if strings.Contains("&"+e.Query, "&"+p[0]+"=") {
			lines = append(lines, p[1]+"='the "+p[0]+" the page before this one answers, URL-encoded'")
			vars = append(vars, p[1])
		}
	}
	lines = append(lines, curl(rc, e), commandLine(name, clean...))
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

// exchanges is every exchange of the check, one line each (method, key or
// query, status), folded where plain writes answered alike (a fixture
// being planted), inside a details block. Only an exchange a finding
// cites shows its body there, unless the evidence for lead shows it
// already; the receipt holds every body.
func (m *markdown) exchanges(res *result, lead *finding) {
	if len(res.Exchanges) == 0 {
		return
	}
	cited := map[int]bool{}
	for _, f := range res.Findings {
		for _, i := range f.Exchanges {
			cited[i] = true
		}
	}
	for _, i := range lead.Exchanges {
		delete(cited, i) // its body is in the evidence above
	}
	m.p("<details>\n<summary>Every exchange of the check (%d); the receipt holds every body</summary>\n\n%s</details>\n\n", len(res.Exchanges), fenced(exchangeLines(res.Exchanges, cited)))
}

// exchangeLines is one line an exchange, numbered from 1, a run of plain
// writes that answered alike and that no finding cites folded into one; a
// cited exchange's line ends with its body.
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
		line := fmt.Sprintf("%d: %s", i+1, exchangeLine(e))
		if body, note := bodyOf(e); cited[i] && e.Error == "" && body != "" {
			line += ": " + note + body
			if e.Truncated {
				line += " (the receipt kept the first 64 KiB)"
			}
		}
		out = append(out, printable(line))
		i++
	}
	return out
}

// exchangeLine is e on one line: its method, key and query, the
// conditional headers it sent, and its status or error.
func exchangeLine(e exchange) string {
	line := e.Method + " /" + e.Key
	if e.Query != "" {
		line += "?" + e.Query
	}
	for _, name := range requestHeaders {
		if v, ok := e.Headers[name]; ok {
			line += " [" + name + ": " + v + "]"
		}
	}
	if e.Error != "" {
		return line + " -> error: " + e.Error
	}
	return line + fmt.Sprintf(" -> %d", e.Status)
}
