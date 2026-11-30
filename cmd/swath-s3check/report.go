// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"encoding/base64"
	"encoding/json"
	"fmt"
	"io"
	"os"
	"path"
	"slices"
	"strconv"
	"strings"
	"unicode/utf8"
)

// The report is for a store's engineers, who may never have heard of
// Swath: it says why listing behavior matters, what ran, and, for each
// check that did not conform, its rule and the exchanges behind it. It is
// made from the receipt alone, which the run has already scrubbed.
const (
	pageURL = "https://swath.varve.io/docs/sources/s3-compatible"
	repoURL = "https://github.com/varveio/swath"

	shownExchanges = 20  // lines of exchanges a check shows; the receipt has the rest
	shownBody      = 600 // bytes of a body an exchange shows
	shownFinding   = 160 // bytes of the first finding in the summary table
)

var basisText = map[basis]string{
	documented:  "documented: AWS's S3 documentation states this rule",
	established: "established: AWS S3 does this but does not promise it, so a store that does otherwise differs rather than deviates",
	capability:  "capability: what a store accepts; AWS S3 accepts it",
}

// report renders the receipt at file as Markdown on w.
func report(w io.Writer, file string) error {
	b, err := os.ReadFile(file)
	if err != nil {
		return err
	}
	var r receipt
	if err := json.Unmarshal(b, &r); err != nil {
		return fmt.Errorf("%s: %w", file, err)
	}
	switch {
	case len(r.Results) == 0:
		return fmt.Errorf("%s: not a receipt: it holds no results", file)
	case slices.Contains(r.Results, nil):
		return fmt.Errorf("%s: not a receipt: a result is null", file)
	}
	var odd, ok, partly []*result // partly: conformed on what could be judged, the rest named
	for _, res := range r.Results {
		switch {
		case res.Verdict != conforms:
			odd = append(odd, res)
		case len(res.Findings) > 0 || len(res.Refused) > 0:
			partly = append(partly, res)
		default:
			ok = append(ok, res)
		}
	}
	var werr error // the first write that failed; the rest are not tried
	p := func(format string, args ...any) {
		if werr == nil {
			_, werr = fmt.Fprintf(w, format, args...)
		}
	}

	p("# S3 listing conformance of %s\n\n", code(r.Endpoint))
	p("[Swath](%s) is an open-source command-line tool that lists and inventories large object stores. "+
		"It lists a bucket in parallel: it splits the key space into ranges and reads each from its own `start-after`, "+
		"so it relies on the order and bounds S3 documents for `ListObjectsV2`: keys in byte order, `start-after` exclusive, "+
		"a continuation token that resumes where its page ended. A store that answers otherwise can make such a lister "+
		"skip or repeat keys without an error. `swath-s3check`, Swath's S3 listing contract checker, writes small fixtures "+
		"under a fresh prefix of a scratch bucket, lists them (and makes a few writes), judges each answer against AWS's "+
		"documentation and recorded AWS behavior, and deletes what it wrote. It shares no code with Swath's lister. "+
		"What it found on other stores is published at %s.\n\n", repoURL, pageURL)

	p("## The run\n\n")
	p("- Date: %s\n", r.Started.UTC().Format("2006-01-02 15:04 UTC"))
	p("- Tool: %s %s\n", r.Tool, code(r.Version))
	p("- Endpoint: %s, region %s\n", code(r.Endpoint), code(r.Region))
	p("- Bucket: %s", code(r.Bucket))
	if r.Versions != "" {
		p("; versioned bucket: %s", code(r.Versions))
	}
	p("\n- Prefix: %s\n", code(r.Prefix))
	p("- %d checks: %s; %d PUTs, %d requests\n", len(r.Results), tallyVerdicts(r.Results), r.Puts, r.Requests)
	if r.Interrupted {
		p("- Interrupted: the checks after the last one listed were not run\n")
	}
	p("\n")

	if len(odd) > 0 {
		p("## Summary\n\n")
		p("%s\n", legend)
		p("| Check | Verdict | First finding |\n|---|---|---|\n")
		for _, res := range odd {
			p("| `%s` | %s | %s |\n", res.ID, verdictOf(res), mdText(excerpt(firstFinding(res), shownFinding)))
		}
		p("\n")
		for _, res := range odd {
			p("### %s\n\n", res.ID)
			basis := basisText[res.Basis]
			if res.Doc != "" {
				basis += " (<" + res.Doc + ">)"
			}
			p("Rule: %s.\n\nBasis: %s.\n\n", mdText(res.Rule), basis)
			p("Verdict: %s.\n\n", verdictOf(res))
			for _, f := range res.Findings {
				p("- %s\n", mdText(f))
			}
			for _, k := range res.Refused {
				p("- refused fixture key: %s\n", mdText(k))
			}
			if res.Error != "" {
				p("- could not be judged: %s\n", mdText(res.Error))
			}
			if firstFinding(res) != "" {
				p("\n")
			}
			if lines := exchangeLines(res.Exchanges); len(lines) > 0 {
				p("Requests and answers, in order (method, key and query as sent, status, body):\n\n%s", fenced(lines))
			}
		}
	}
	if len(ok)+len(partly) > 0 {
		p("## Checks that conformed\n\n")
		if len(ok) > 0 {
			ids := make([]string, len(ok))
			for i, res := range ok {
				ids[i] = "`" + res.ID + "`"
			}
			p("%s.\n\n", strings.Join(ids, ", "))
		}
		if len(partly) > 0 {
			p("These conformed on what they could judge; what they could not is named:\n\n")
			for _, res := range partly {
				notes := slices.Clone(res.Findings)
				for _, k := range res.Refused {
					notes = append(notes, "refused fixture key: "+k)
				}
				p("- `%s`: %s\n", res.ID, mdText(strings.Join(notes, "; ")))
			}
			p("\n")
		}
	}

	p("## Cleanup\n\n")
	switch {
	case len(r.Leftovers) > 0:
		left := make([]string, len(r.Leftovers))
		for i, l := range r.Leftovers {
			left[i] = printable(l)
		}
		p("The cleanup could not show these deleted; the store may still hold them:\n\n%s", fenced(left))
	case r.Config != nil && r.Config.Mode == "read-only":
		p("The run wrote nothing (`-read-only`).\n\n")
	case r.Kept:
		p("The run kept what it wrote (`-keep` or `-plant-only`): no cleanup ran.\n\n")
	case r.Config == nil:
		p("The receipt lists nothing the cleanup could not delete; it predates recording whether a cleanup ran.\n\n")
	default:
		p("The cleanup deleted everything the run wrote.\n\n")
	}

	p("## Reproduce\n\n")
	if r.Config != nil && r.Config.Anonymous {
		p("From a clone of %s (the run sent its requests unsigned):\n\n", repoURL)
	} else {
		p("From a clone of %s, with the AWS credential chain (environment or shared files) holding keys for the buckets:\n\n", repoURL)
	}
	p("%s", fenced([]string{reproduce(&r)}))
	if strings.Contains(r.Endpoint, "ACCOUNT") || r.Endpoint == "redacted" {
		p("The receipt masks the endpoint's account labels: put them back.\n\n")
	}
	if r.Config == nil {
		p("The receipt predates recording the run's seed, addressing, signing and mode: the command may be incomplete.\n\n")
	}
	if c := r.Config; c != nil && c.Mode == "read-only" && c.Journal != "" {
		p("The run judged the fixture that a `-plant-only` run's journal, %s, records as stored, and needs that journal: "+
			"without it every fixture key counts as stored, and the verdicts can differ.\n\n", code(c.Journal))
	}

	p("## What a pass means\n\n")
	p("A check that conforms answered as AWS S3 does, on this endpoint, in this configuration, on this date. " +
		"The report covers the checks listed here and nothing else: not other endpoints, regions or bucket settings, " +
		"not the S3 API beyond listing and the few writes the checks make. A skipped check covers nothing.\n")
	return werr
}

// tallyVerdicts is how many results have each verdict, conforming first,
// the verdicts no result has left out.
func tallyVerdicts(results []*result) string {
	n := map[verdict]int{}
	for _, r := range results {
		n[r.Verdict]++
	}
	var parts []string
	for _, v := range []verdict{conforms, deviates, differs, skipped, planted, failed} {
		if n[v] > 0 {
			parts = append(parts, fmt.Sprintf("%s %d", v, n[v]))
		}
	}
	return strings.Join(parts, ", ")
}

func verdictOf(res *result) string {
	return strings.TrimSpace(string(res.Verdict) + " " + string(res.Severity))
}

func firstFinding(res *result) string {
	switch {
	case len(res.Findings) > 0:
		return res.Findings[0]
	case res.Error != "":
		return res.Error
	case len(res.Refused) > 0:
		return fmt.Sprintf("%d fixture keys refused", len(res.Refused))
	}
	return ""
}

// reproduce is the command that runs the receipt's checks again on its
// endpoint and buckets, under a fresh prefix of the same folder.
func reproduce(r *receipt) string {
	args := []string{"-endpoint", r.Endpoint, "-region", r.Region, "-bucket", r.Bucket}
	if r.Versions != "" {
		args = append(args, "-versions-bucket", r.Versions)
	}
	c := r.Config
	if c == nil {
		c = &runConfig{Seed: defaultSeed} // an older receipt: what it does not record is taken as the default
	}
	if c.VirtualHost {
		args = append(args, "-virtual-host")
	}
	if c.Anonymous {
		args = append(args, "-anonymous")
	}
	switch dir := path.Dir(strings.TrimSuffix(r.Prefix, "/")) + "/"; {
	case c.Mode == "read-only" && c.Journal != "":
		args = append(args, "-read-only", "-journal", c.Journal) // it names the prefix and what was stored
	case c.Mode == "read-only":
		args = append(args, "-read-only", "-root", r.Prefix) // the planted fixture is judged where it is
	case dir != "swath-s3check/" && dir != "./":
		args = append(args, "-prefix", dir)
	}
	if c.Mode == "plant-only" {
		args = append(args, "-plant-only")
	}
	if c.Seed != defaultSeed {
		args = append(args, "-seed", strconv.FormatUint(c.Seed, 10))
	}
	var ran, def, costly []string
	for _, res := range r.Results {
		ran = append(ran, res.ID)
	}
	for _, c := range catalog(defaultSeed) {
		if !c.costly {
			def = append(def, c.id)
		}
		costly = append(costly, c.id)
	}
	switch {
	case slices.Equal(ran, costly):
		args = append(args, "-costly")
	case !slices.Equal(ran, def):
		args = append(args, "-run", strings.Join(ran, ","))
	}
	return command(append(args, "-receipt", "run.json"))
}

// exchangeLines is one line an exchange, a run of plain writes that
// answered alike (a fixture being planted) folded into one.
func exchangeLines(es []exchange) []string {
	var out []string
	for i := 0; i < len(es); {
		e, n := es[i], 1
		plain := func(x exchange) bool {
			return x.Method == "PUT" && x.Query == "" && x.Body == "" && x.Error == "" && x.Status == e.Status
		}
		for plain(e) && i+n < len(es) && plain(es[i+n]) {
			n++
		}
		if len(out) == shownExchanges {
			out = append(out, fmt.Sprintf("... %d more in the receipt", len(es)-i))
			break
		}
		if n > 1 {
			out = append(out, printable(fmt.Sprintf("%d x %s /%s ... /%s -> %d", n, e.Method, e.Key, es[i+n-1].Key, e.Status)))
			i += n
			continue
		}
		line := e.Method + " /" + e.Key
		if e.Query != "" {
			line += "?" + e.Query
		}
		body, sep := e.Body, ": "
		if b, err := base64.StdEncoding.DecodeString(body); e.Base64 && err == nil {
			body, sep = string(b), ", not UTF-8: " // printable escapes its invalid bytes
		}
		switch {
		case e.Error != "":
			line += " -> error: " + e.Error
		case body == "":
			line += fmt.Sprintf(" -> %d", e.Status)
		default:
			line += fmt.Sprintf(" -> %d%s%s", e.Status, sep, excerpt(body, shownBody))
		}
		if e.Truncated {
			line += " (the receipt kept the first 64 KiB)"
		}
		out = append(out, printable(line))
		i++
	}
	return out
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
func fenced(lines []string) string {
	s := strings.Join(lines, "\n")
	f := fence(s, "```")
	return f + "\n" + s + "\n" + f + "\n\n"
}

// fence is the shortest run of backticks, from f, that s does not hold:
// longer than any run in s, so s cannot end the span or block.
func fence(s, f string) string {
	for strings.Contains(s, f) {
		f += "`"
	}
	return f
}
