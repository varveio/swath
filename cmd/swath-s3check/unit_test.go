// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"go/ast"
	"go/parser"
	"go/token"
	"io"
	"net/url"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/source/keyrange"
)

// TestSafeBoundIsSwaths: the tool's copy of the bound rule agrees with
// swath's (keyrange.SafeKey), scalar by scalar, so no check sends a bound
// swath would not.
func TestSafeBoundIsSwaths(t *testing.T) {
	for r := rune(0); r <= 0x10FFFF; r++ {
		if r >= 0xD800 && r <= 0xDFFF {
			continue
		}
		s := "k" + string(r)
		if safeBound(s) != keyrange.SafeKey(s) {
			t.Fatalf("U+%04X: safeBound %v, keyrange.SafeKey %v", r, safeBound(s), keyrange.SafeKey(s))
		}
	}
	for _, s := range []string{"\xff", "a\xc3", ""} {
		if safeBound(s) != keyrange.SafeKey(s) {
			t.Errorf("%q: safeBound %v, keyrange.SafeKey %v", s, safeBound(s), keyrange.SafeKey(s))
		}
	}
}

// TestEscape: keys and query values are sent percent-encoded byte by byte,
// a space as %20 and + as %2B, '/' kept only in a path.
func TestEscape(t *testing.T) {
	for in, want := range map[[2]string]string{
		{"a b+c", "q"}:           "a%20b%2Bc",
		{"a/b", "path"}:          "a/b",
		{"a/b", "q"}:             "a%2Fb",
		{"\u00e9\x01\xff~", "q"}: "%C3%A9%01%FF~",
		{"A-Z_a.z~09", "q"}:      "A-Z_a.z~09",
		{"%41", "path"}:          "%2541",
	} {
		if got := escape(in[0], in[1] == "path"); got != want {
			t.Errorf("escape(%q, %s) = %q, want %q", in[0], in[1], got, want)
		}
	}
}

// TestScrubber: a recorded body keeps no signing echo, owner id, access
// key id or account id.
func TestScrubber(t *testing.T) {
	body := `<Error><Code>SignatureDoesNotMatch</Code><AWSAccessKeyId>` + canary + `</AWSAccessKeyId>` +
		`<StringToSign>AWS4-HMAC-SHA256 x</StringToSign><CanonicalRequest>GET /b</CanonicalRequest>` +
		`<Owner><ID>0123abcd</ID><DisplayName>me</DisplayName></Owner>` +
		`<Message>bucket at 0123456789abcdef0123456789abcdef.r2 for ` + canary + `</Message></Error>`
	e := exchange{Body: scrubber(secretsOf(canary), []string{"0123456789abcdef0123456789abcdef"}).text(body)}
	for _, leak := range []string{canary, "AWS4-HMAC", "GET /b", "0123abcd", ">me<", "0123456789abcdef0123456789abcdef"} {
		if strings.Contains(e.Body, leak) {
			t.Errorf("%q survives: %s", leak, e.Body)
		}
	}
	if !strings.Contains(e.Body, "SignatureDoesNotMatch") {
		t.Errorf("the error code was scrubbed too: %s", e.Body)
	}
	if got := redactHost("https", "0123456789abcdef0123456789abcdef.r2.cloudflarestorage.com", false); got != "https://ACCOUNT.r2.cloudflarestorage.com" {
		t.Errorf("redactHost: %s", got)
	}
}

// TestVersion: --version (and version) prints the build as build.sh stamps it, in the form
// the release checks of every command (NAME X.Y.Z (COMMIT)), then the website's address, and the
// receipt and the header record the same build.
func TestVersion(t *testing.T) {
	oldVersion, oldRevision := buildinfo.Version, buildinfo.Revision
	defer func() { buildinfo.Version, buildinfo.Revision = oldVersion, oldRevision }()
	buildinfo.Version, buildinfo.Revision = "1.2.3", "0123456789abcdef0123456789abcdef01234567"
	var out strings.Builder
	for _, args := range [][]string{{"--version"}, {"-version"}, {"version"}} {
		out.Reset()
		if code := run(args, &out, io.Discard); code != 0 {
			t.Fatalf("%s exited %d", args, code)
		}
		if want := "swath-s3check 1.2.3 (0123456789abcdef0123456789abcdef01234567)\n" + buildinfo.Homepage + "\n"; out.String() != want {
			t.Fatalf("%s printed %q, want %q", args, out.String(), want)
		}
	}
	for _, page := range []string{pageURL, checksURL} {
		if !strings.HasPrefix(page, buildinfo.Homepage+"/") {
			t.Errorf("the report sends its reader to %s, which is not on the website %s", page, buildinfo.Homepage)
		}
	}
	if got, want := buildVersion(), "1.2.3 (0123456789abcdef0123456789abcdef01234567)"; got != want {
		t.Fatalf("the receipt's version is %q, want %q", got, want)
	}
}

// TestRunRoot: a run's prefix is fresh and under --prefix; an empty or
// file-like --prefix is refused.
func TestRunRoot(t *testing.T) {
	for _, p := range []string{"", "swath-s3check"} {
		if _, err := runRoot(p, nowForTest, 1); err == nil {
			t.Errorf("--prefix %q accepted", p)
		}
	}
	// 64 random bits: runs started in the same second on one bucket (a CI
	// matrix) do not meet.
	for rnd, want := range map[uint64]string{0xbeef: "000000000000beef", 0xfedcba9876543210: "fedcba9876543210"} {
		if r, _ := runRoot("swath-s3check/", nowForTest, rnd); r != "swath-s3check/20261129T120000Z-"+want+"/" {
			t.Errorf("runRoot: %q", r)
		}
	}
}

// TestSummary: a check's line shows its first finding, for differs as for
// deviates, and an error's cause; the summary counts the verdicts, and
// gives the legend when a check does not conform; -v adds each rule,
// every finding and refusal, and the legend always; a long key is cut.
func TestSummary(t *testing.T) {
	long := "p/" + strings.Repeat("x", 1022)
	rc := &receipt{Results: []*result{
		{ID: "a", Verdict: deviates, Severity: silent, Rule: "keys are listed", Basis: documented,
			Findings: []finding{{Severity: silent, Text: "keys missing"}, {Severity: silent, Text: "more missing"}}, Refused: []string{quoteKey(long) + ": 400 KeyTooLong"}},
		{ID: "b", Verdict: differs, Findings: []finding{{Severity: difference, Text: "refuses NUL"}}},
		{ID: "c", Verdict: failed, Error: "500 InternalError"},
		{ID: "d", Verdict: conforms},
	}}
	var b strings.Builder
	for _, res := range rc.Results {
		checkLines(&b, "", res, false)
	}
	rc.summary(&b, false)
	for _, want := range []string{"keys missing (+1 more) [1 fixture keys refused]", "refuses NUL", "500 InternalError", "4 checks: conforms 1, deviates 1, differs 1, error 1; ", "silent: a client", "-v shows"} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("the summary lacks %q:\n%s", want, b.String())
		}
	}
	for _, absent := range []string{"\n  stop: ", "\n  minor: ", "\nskipped: ", "\nplanted: ", "\nnot judged: "} {
		if strings.Contains(b.String(), absent) {
			t.Errorf("the legend explains %q, which the run does not hold:\n%s", strings.TrimSpace(absent), b.String())
		}
	}
	b.Reset()
	for _, res := range rc.Results {
		checkLines(&b, "", res, true)
	}
	rc.summary(&b, true)
	for _, want := range []string{"rule (documented): keys are listed", "also: deviates silent more missing", `"p/xxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxxx"… (1024 bytes): 400 KeyTooLong`, "silent: a client"} {
		if !strings.Contains(b.String(), want) {
			t.Errorf("the verbose summary lacks %q:\n%s", want, b.String())
		}
	}
	for _, line := range strings.Split(b.String(), "\n") {
		if len(line) > 200 {
			t.Errorf("a line of %d bytes: %.80s…", len(line), line)
		}
	}
	b.Reset()
	(&receipt{Results: rc.Results[3:]}).summary(&b, false)
	if strings.Contains(b.String(), "silent: a client") {
		t.Errorf("the legend of a run where every check conforms:\n%s", b.String())
	}
}

// TestURLs: path-style and virtual-host addressing, a key escaped byte by
// byte and its '/' kept.
func TestURLs(t *testing.T) {
	ep, _ := url.Parse("https://s3.example.com")
	r := &request{Key: "a b/é", Query: [][2]string{{"versionId", "v+1"}}}
	for vh, want := range map[bool]string{false: "https://s3.example.com/bkt/a%20b/%C3%A9?versionId=v%2B1", true: "https://bkt.s3.example.com/a%20b/%C3%A9?versionId=v%2B1"} {
		s := &store{endpoint: ep, bucket: "bkt", virtualHost: vh}
		if got := s.url(r).String(); got != want {
			t.Errorf("virtual host %v: %s, want %s", vh, got, want)
		}
	}
}

// TestShape: a page is checked against its request: a key outside the
// prefix (silent), a key holding the delimiter past the prefix, a common
// prefix that is the prefix itself or lacks the delimiter (stop).
func TestShape(t *testing.T) {
	for _, c := range []struct {
		name string
		q    listQuery
		p    listPage
		want severity
	}{
		{"fine", listQuery{Prefix: "p/", Delimiter: "/"}, listPage{Keys: []string{"p/a"}, Prefixes: []string{"p/b/"}}, ""},
		{"outside", listQuery{Prefix: "p/"}, listPage{Keys: []string{"P/a"}}, silent},
		{"not rolled up", listQuery{Prefix: "p/", Delimiter: "/"}, listPage{Keys: []string{"p/b/c"}}, stop},
		{"self prefix", listQuery{Prefix: "p/", Delimiter: "/"}, listPage{Prefixes: []string{"p/"}}, stop},
		{"no delimiter", listQuery{Prefix: "p/", Delimiter: "/"}, listPage{Prefixes: []string{"p/b"}}, stop},
		{"two levels", listQuery{Prefix: "p/", Delimiter: "/"}, listPage{Prefixes: []string{"p/b/c/"}}, stop},
		{"invalid prefix not judged", listQuery{Prefix: "p/\xc3"}, listPage{Keys: []string{"p/\ufffdy"}}, ""},
	} {
		tt := &checkRun{res: &result{}}
		tt.shape(c.q, &c.p)
		if tt.res.Severity != c.want {
			t.Errorf("%s: severity %q %v, want %q", c.name, tt.res.Severity, texts(tt.res), c.want)
		}
	}
}

// TestVerdictsComplete: verdicts, which the report's count ranges over,
// holds every verdict constant check.go declares, once: a new verdict
// cannot go missing from the count.
func TestVerdictsComplete(t *testing.T) {
	f, err := parser.ParseFile(token.NewFileSet(), "check.go", nil, 0)
	if err != nil {
		t.Fatal(err)
	}
	var declared []verdict
	for _, d := range f.Decls {
		if g, ok := d.(*ast.GenDecl); ok && g.Tok == token.CONST {
			for _, spec := range g.Specs {
				if v := spec.(*ast.ValueSpec); v.Type != nil && fmt.Sprint(v.Type) == "verdict" {
					lit, _ := strconv.Unquote(v.Values[0].(*ast.BasicLit).Value)
					declared = append(declared, verdict(lit))
				}
			}
		}
	}
	if !slices.Equal(slices.Sorted(slices.Values(declared)), slices.Sorted(slices.Values(verdicts))) {
		t.Errorf("verdicts is %v; check.go declares %v", verdicts, declared)
	}
}
