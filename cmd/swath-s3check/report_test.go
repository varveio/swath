// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/base64"
	"errors"
	"io"
	"os"
	"path/filepath"
	"regexp"
	"strings"
	"testing"
)

// lastModified is the fake's clock in a listing body: the one part of a
// run against it that changes from one run to the next.
var lastModified = regexp.MustCompile(`<LastModified>[^<]*</LastModified>`)

// TestReportGolden: -report renders a receipt, here of a run against a
// fake with a measured deviation (MinIO's start-after inside a folder), a
// missing feature (B2's 501 to conditional writes) and a difference (a
// prefix that is not UTF-8 matched as bytes), as testdata's golden
// Markdown. It reads nothing but the receipt: no endpoint, no
// credentials. Run with UPDATE=1 to rewrite it.
func TestReportGolden(t *testing.T) {
	t.Parallel()
	const golden = "testdata/report.golden"
	run := runOnFake(t, quirks{minioFolder: true, b2NoConditional: true, bytePrefix: true}, true)
	rc := &receipt{Tool: "swath-s3check", Version: "v0.5.0 0123456789abcdef", Started: nowForTest,
		Endpoint: "https://s3.ACCOUNT.example.com", Region: "us-east-1", Bucket: "bkt", Versions: "vbkt",
		Prefix: run.root, Config: &runConfig{Seed: 1}, Results: run.order} // runOnFake runs catalog(1)
	rc.tally()
	for _, res := range rc.Results {
		for i, e := range res.Exchanges {
			res.Exchanges[i].Body = lastModified.ReplaceAllString(e.Body, "<LastModified>2026-11-29T12:00:00.000Z</LastModified>")
		}
	}
	path := filepath.Join(t.TempDir(), "run.json")
	if err := rc.write(path); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if code := (&options{report: path}).main(&out, io.Discard); code != 0 {
		t.Fatalf("-report exits %d", code)
	}
	got := out.String()
	if strings.Contains(got, canary) {
		t.Error("the report holds the access key id")
	}
	if os.Getenv("UPDATE") != "" {
		if err := os.WriteFile(golden, []byte(got), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	want, err := os.ReadFile(golden)
	if err != nil {
		t.Fatal(err)
	}
	if string(want) != got {
		t.Fatalf("the report changed: run UPDATE=1 go test ./cmd/swath-s3check -run TestReportGolden\ngot:\n%s", got)
	}
}

// TestReportText: what a store sent cannot break the report's Markdown or
// reach the reader's terminal: control characters are escaped, markup
// characters in prose are literal, and a fence outlasts the backticks it
// holds.
func TestReportText(t *testing.T) {
	if got, want := mdText("a|b *c* <d>\x01"), `a\|b \*c\* \<d\>\x01`; got != want {
		t.Errorf("mdText: %q, want %q", got, want)
	}
	if got, want := code("a`b"), "`` a`b ``"; got != want {
		t.Errorf("code: %q, want %q", got, want)
	}
	if got := fenced([]string{"x ```` y"}); !strings.HasPrefix(got, "`````\n") {
		t.Errorf("fenced: %q", got)
	}
	lines := exchangeLines([]exchange{{Method: "PUT", Key: "a", Status: 200}, {Method: "PUT", Key: "b", Status: 200},
		{Method: "GET", Query: "list-type=2", Status: 200, Body: "<K>\x1f\n</K>"},
		{Method: "GET", Status: 200, Body: base64.StdEncoding.EncodeToString([]byte("<P>\xc3</P>")), Base64: true}})
	want := []string{"2 x PUT /a ... /b -> 200", `GET /?list-type=2 -> 200: <K>\x1f\x0a</K>`, `GET / -> 200, not UTF-8: <P>\xc3</P>`}
	if strings.Join(lines, "\n") != strings.Join(want, "\n") {
		t.Errorf("exchangeLines: %q, want %q", lines, want)
	}
}

// TestReportRefusesWhatIsNotAReceipt: a file that is not a receipt (no
// results, or a result that is null) is an error (exit 2), not an empty
// report or a crash.
func TestReportRefusesWhatIsNotAReceipt(t *testing.T) {
	for _, body := range []string{`{"tool":"x"}`, `{"tool":"x","results":[null]}`, `{"results":[{"id":"a","verdict":"conforms"},null]}`} {
		path := filepath.Join(t.TempDir(), "x.json")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if code := (&options{report: path}).main(&out, io.Discard); code != 2 || out.Len() > 0 {
			t.Errorf("%s: exit %d, output %q", body, code, out.String())
		}
	}
}

// renderReceipt is -report on rc, written to a file as a run writes it.
func renderReceipt(t *testing.T, rc *receipt) string {
	t.Helper()
	path := filepath.Join(t.TempDir(), "run.json")
	if err := rc.write(path); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := report(&out, path); err != nil {
		t.Fatal(err)
	}
	return out.String()
}

// TestReportCompleteness: the report says what the receipt says about the
// run beyond its verdicts: a run interrupted, what the cleanup could not
// delete, a check that conformed on what it could judge, and the options
// that repeating it needs (seed, addressing, signing, mode, the endpoint's
// path).
func TestReportCompleteness(t *testing.T) {
	rc := &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com/store", Region: "r", Bucket: "b",
		Prefix: "swath-s3check/20261129T120000Z-beef/", Interrupted: true, Leftovers: []string{`bucket "k": versions [v1] still listed`},
		Config:  &runConfig{Seed: 7, VirtualHost: true, Anonymous: true, Mode: "read-only"},
		Results: []*result{{ID: "key-charset", Verdict: conforms, Findings: []string{"not judged, the store answers the write with a server error: NUL (500 InternalError)"}}}}
	got := renderReceipt(t, rc)
	for _, want := range []string{
		"Interrupted: the checks after the last one listed were not run",
		`bucket "k": versions [v1] still listed`,
		"`key-charset`: not judged, the store answers the write with a server error",
		"-endpoint https://s3.example.com/store", "-seed 7", "-virtual-host", "-anonymous", "-read-only -root swath-s3check/20261129T120000Z-beef/",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the report lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "may be incomplete") {
		t.Error("a receipt that records its options is called incomplete")
	}
	rc.Config, rc.Interrupted, rc.Leftovers = nil, false, nil
	if got := renderReceipt(t, rc); !strings.Contains(got, "may be incomplete") {
		t.Errorf("a receipt from before the options were recorded: no warning:\n%s", got)
	}
}

// TestReportReadOnlyNeedsJournal: a -read-only run judged from a
// -plant-only run's journal took from it which fixture keys the store
// holds. Its command names the journal, and the report says the run needs
// it: without it every fixture key would count as stored.
func TestReportReadOnlyNeedsJournal(t *testing.T) {
	rc := &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com", Region: "r", Bucket: "b",
		Prefix: "swath-s3check/20261129T120000Z-beef/", Config: &runConfig{Seed: defaultSeed, Mode: "read-only", Journal: "plant.journal"},
		Results: []*result{{ID: "order-prefix-key", Verdict: conforms}}}
	got := renderReceipt(t, rc)
	for _, want := range []string{"-read-only -journal plant.journal", "needs that journal"} {
		if !strings.Contains(got, want) {
			t.Errorf("the report lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "-root") {
		t.Errorf("the command judges the prefix without the journal:\n%s", got)
	}
}

// TestReportRefusedKeysOfAConformingCheck: a check that conformed on the
// fixture keys the store took, with others refused, is not a plain pass:
// it is listed with what it could not judge, its refused keys included.
func TestReportRefusedKeysOfAConformingCheck(t *testing.T) {
	rc := &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com", Region: "r", Bucket: "b",
		Prefix: "swath-s3check/20261129T120000Z-beef/", Config: &runConfig{Seed: defaultSeed},
		Results: []*result{{ID: "token-resume", Verdict: conforms, Refused: []string{`"c.": 400 InvalidRequest`}}}}
	got := renderReceipt(t, rc)
	if !strings.Contains(got, "`token-resume`: refused fixture key: \"c.\": 400 InvalidRequest") {
		t.Errorf("the refused key is not named:\n%s", got)
	}
	if strings.Contains(got, "## Checks that conformed\n\n`token-resume`") {
		t.Errorf("listed as a plain pass:\n%s", got)
	}
}

// failingWriter takes n bytes, then fails every write.
type failingWriter struct{ n int }

func (w *failingWriter) Write(b []byte) (int, error) {
	if len(b) > w.n {
		k := w.n
		w.n = 0
		return k, errors.New("no space left on device")
	}
	w.n -= len(b)
	return len(b), nil
}

// TestReportWriteFails: a report whose output cannot be written is an
// error (exit 2) naming the first failure, not a report half written and
// exit 0.
func TestReportWriteFails(t *testing.T) {
	path := filepath.Join(t.TempDir(), "run.json")
	rc := &receipt{Tool: "swath-s3check", Started: nowForTest, Prefix: "swath-s3check/x/", Results: []*result{{ID: "a", Verdict: conforms}}}
	if err := rc.write(path); err != nil {
		t.Fatal(err)
	}
	var errs bytes.Buffer
	if code := (&options{report: path}).main(&failingWriter{n: 100}, &errs); code != 2 || !strings.Contains(errs.String(), "no space left on device") {
		t.Errorf("exit %d, stderr %q", code, errs.String())
	}
}

// TestReportCounts: the run's line counts each verdict apart (a skipped
// check, or one not yet judged, is not one that failed a rule), and the
// summary's legend is the one the console prints, saying what skipped
// means for a check that ran but could not be judged.
func TestReportCounts(t *testing.T) {
	rc := &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com", Region: "r", Bucket: "b",
		Prefix: "swath-s3check/20261129T120000Z-beef/", Config: &runConfig{Seed: defaultSeed},
		Results: []*result{
			{ID: "a", Verdict: conforms}, {ID: "b", Verdict: conforms},
			{ID: "c", Verdict: deviates, Severity: stop, Findings: []string{"x"}},
			{ID: "d", Verdict: differs, Findings: []string{"y"}},
			{ID: "e", Verdict: skipped, Error: "needs -versions-bucket"},
			{ID: "f", Verdict: skipped, Error: "not judged, the store answers the listing with a server error: 500 InternalError"},
			{ID: "g", Verdict: failed, Error: "429 TooManyRequests"},
		}}
	got := renderReceipt(t, rc)
	if want := "- 7 checks: conforms 2, deviates 1, differs 1, skipped 2, error 1; 0 PUTs, 0 requests\n"; !strings.Contains(got, want) {
		t.Errorf("the report lacks %q:\n%s", want, got)
	}
	if !strings.Contains(got, legend) {
		t.Errorf("the report's summary is not the legend:\n%s", got)
	}
	if !strings.Contains(legend, "not judged") {
		t.Errorf("the legend does not say what a skipped check that was not judged is: %q", legend)
	}
}
