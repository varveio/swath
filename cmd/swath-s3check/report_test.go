// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/base64"
	"errors"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"regexp"
	"slices"
	"strings"
	"testing"
)

// lastModified is the fake's clock in a listing body: the one part of a
// run against it that changes from one run to the next.
var lastModified = regexp.MustCompile(`<LastModified>[^<]*</LastModified>`)

// fakeReceipt is the receipt of run, a run of catalog(1) against the fake
// as the golden report shows it: its clock fixed, its durations zero.
func fakeReceipt(run fakeRun) *receipt {
	rc := &receipt{Schema: receiptSchema, Tool: "swath-s3check", Version: "v0.5.0 0123456789abcdef", Started: nowForTest,
		Endpoint: "https://s3.ACCOUNT.example.com", Region: "us-east-1", Bucket: "bkt", Versions: "vbkt",
		Prefix: run.root, Config: runConfig{Seed: 1, Costly: true, Timeout: "30s"}, Results: run.order, // runOnFake runs catalog(1)
		Completed: true, Cleanup: cleanupOf(true, false, run.left)}
	rc.tally()
	rc.Requests.Preflight, rc.Requests.Cleanup = 4, 2000
	for _, res := range rc.Results {
		res.Seconds = 0
		for i, e := range res.Exchanges {
			res.Exchanges[i].Body = lastModified.ReplaceAllString(e.Body, "<LastModified>2026-11-29T12:00:00.000Z</LastModified>")
		}
	}
	return rc
}

// TestReportGolden: the report renders a receipt, here of a run against a
// fake with a measured deviation (MinIO's start-after inside a folder), a
// missing feature (B2's 501 to conditional writes), a difference (a
// prefix that is not UTF-8 matched as bytes) and a conditional write that
// overwrites (Garage's), as testdata's golden Markdown. It reads nothing
// but the receipt: no endpoint, no credentials. Run with UPDATE=1 to
// rewrite it.
func TestReportGolden(t *testing.T) {
	t.Parallel()
	const golden = "testdata/report.golden"
	rc := fakeReceipt(runOnFake(t, quirks{minioFolder: true, ignoreIfNoneMatch: true, bytePrefix: true}, true))
	path := filepath.Join(t.TempDir(), "run.json")
	if err := rc.write(path); err != nil {
		t.Fatal(err)
	}
	var out bytes.Buffer
	if err := report(&out, path); err != nil {
		t.Fatalf("report: %v", err)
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
	es := []exchange{{Method: "PUT", Key: "a", Status: 200}, {Method: "PUT", Key: "b", Status: 200},
		{Method: "GET", Query: "list-type=2", Status: 200, Body: "<K>\x1f\n</K>"},
		{Method: "GET", Status: 200, Body: base64.StdEncoding.EncodeToString([]byte("<P>\xc3</P>")), Base64: true}}
	for _, c := range []struct {
		cited map[int]bool
		want  []string
	}{
		{map[int]bool{2: true, 3: true}, []string{"1\u20132: 2 x PUT /a ... /b -> 200", `3: GET /?list-type=2 -> 200: <K>\x1f\x0a</K>`,
			`4: GET / -> 200: (the body is not UTF-8: its invalid bytes are written \xNN) <P>\xc3</P>`}},
		{nil, []string{"1\u20132: 2 x PUT /a ... /b -> 200", "3: GET /?list-type=2 -> 200", "4: GET / -> 200"}}, // no body unless cited
	} {
		if lines := exchangeLines(es, c.cited); strings.Join(lines, "\n") != strings.Join(c.want, "\n") {
			t.Errorf("exchangeLines: %q, want %q", lines, c.want)
		}
	}
}

// TestReportRefusesWhatIsNotAReceipt: a file that is not a receipt this
// build reads (another schema, a completed run with no results, a result
// that is null) is an error (exit 2), not an empty report or a crash.
func TestReportRefusesWhatIsNotAReceipt(t *testing.T) {
	for _, body := range []string{
		`{"tool":"x","results":[{"id":"a","verdict":"conforms"}],"completed":true}`, // no schema: an older receipt
		`{"schema":1,"tool":"x","completed":true}`,
		`{"schema":1,"tool":"x","results":[null]}`,
		`{"schema":1,"results":[{"id":"a","verdict":"conforms"},null]}`,
	} {
		path := filepath.Join(t.TempDir(), "x.json")
		if err := os.WriteFile(path, []byte(body), 0o600); err != nil {
			t.Fatal(err)
		}
		var out bytes.Buffer
		if code := run([]string{"report", path}, &out, io.Discard); code != 2 || out.Len() > 0 {
			t.Errorf("%s: exit %d, output %q", body, code, out.String())
		}
	}
}

// renderReceipt is the report of rc, written to a file as a run writes it.
func renderReceipt(t *testing.T, rc *receipt) string {
	t.Helper()
	rc.Schema = receiptSchema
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
// run beyond its verdicts: a run that did not complete and why, what the
// cleanup could not delete (in the headline too), a check that conformed
// on what it could judge, and the options that repeating it needs (seed,
// addressing, signing, mode, the endpoint's path).
func TestReportCompleteness(t *testing.T) {
	rc := &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com/store", Region: "r", Bucket: "b",
		Prefix: "swath-s3check/20261129T120000Z-beef/", Stopped: "interrupted: the checks after the last result were not run",
		Cleanup: cleaned{State: cleanupLeft, Left: []string{`bucket "k": versions [v1] still listed`}},
		Config:  runConfig{Seed: 7, VirtualHost: true, Anonymous: true, Mode: modeJudge, Timeout: "5s"},
		Results: []*result{{ID: "key-charset", Verdict: conforms, Findings: []finding{{Severity: remark, Text: "the store answers the write with a server error: NUL (500 InternalError)"}}}}}
	got := renderReceipt(t, rc)
	headline := strings.SplitN(got, "\n\n", 3)[1]
	for _, want := range []string{"The run did not complete (interrupted", "the cleanup could not show 1 object deleted"} {
		if !strings.Contains(headline, want) {
			t.Errorf("the headline lacks %q:\n%s", want, headline)
		}
	}
	for _, want := range []string{
		`bucket "k": versions [v1] still listed`,
		"`key-charset`: not judged: the store answers the write with a server error",
		"--endpoint https://s3.example.com/store", "--seed 7", "--virtual-host", "--anonymous", "fixture judge --root swath-s3check/20261129T120000Z-beef/",
		"--timeout 5s",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the report lacks %q:\n%s", want, got)
		}
	}
}

// TestReportReadOnlyNeedsJournal: a judging run from a planting run's
// journal took from it which fixture keys the store holds. Its command
// names the journal, and the report says the run needs it: without it
// every fixture key would count as stored.
func TestReportReadOnlyNeedsJournal(t *testing.T) {
	rc := &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com", Region: "r", Bucket: "b",
		Prefix: "swath-s3check/20261129T120000Z-beef/", Config: runConfig{Seed: defaultSeed, Mode: modeJudge, Journal: "plant.journal"},
		Completed: true, Results: []*result{{ID: "order-prefix-key", Verdict: conforms}}}
	got := renderReceipt(t, rc)
	for _, want := range []string{"swath-s3check fixture judge --journal plant.journal", "needs that journal"} {
		if !strings.Contains(got, want) {
			t.Errorf("the report lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "--root") {
		t.Errorf("the command judges the prefix without the journal:\n%s", got)
	}
}

// TestReportRefusedKeysOfAConformingCheck: a check that conformed on the
// fixture keys the store took, with others refused, is not a plain pass:
// it is listed with what it could not judge, its refused keys included.
func TestReportRefusedKeysOfAConformingCheck(t *testing.T) {
	rc := &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com", Region: "r", Bucket: "b",
		Prefix: "swath-s3check/20261129T120000Z-beef/", Config: runConfig{Seed: defaultSeed}, Completed: true,
		Results: []*result{{ID: "token-resume", Verdict: conforms, Refused: []string{`"c.": 400 InvalidRequest`}}}}
	got := renderReceipt(t, rc)
	if !strings.Contains(got, "`token-resume`: refused fixture key: \"c.\": 400 InvalidRequest") {
		t.Errorf("the refused key is not named:\n%s", got)
	}
	if strings.Contains(got, "- Conform: `token-resume`") {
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
	rc := &receipt{Schema: receiptSchema, Tool: "swath-s3check", Started: nowForTest, Prefix: "swath-s3check/x/", Completed: true, Results: []*result{{ID: "a", Verdict: conforms}}}
	if err := rc.write(path); err != nil {
		t.Fatal(err)
	}
	var errs bytes.Buffer
	if code := run([]string{"report", path}, &failingWriter{n: 100}, &errs); code != 2 || !strings.Contains(errs.String(), "no space left on device") {
		t.Errorf("exit %d, stderr %q", code, errs.String())
	}
}

// TestReportCounts: the headline counts deviations, the silent ones among
// them, and differences, and says how many checks conform; the run's line
// counts each verdict apart (a skipped check, or one not yet judged, is
// not one that failed a rule); the legend is the console's, as a list,
// saying what skipped means for a check that ran but could not be judged.
func TestReportCounts(t *testing.T) {
	rc := &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com", Region: "r", Bucket: "b",
		Prefix: "swath-s3check/20261129T120000Z-beef/", Config: runConfig{Seed: defaultSeed}, Completed: true,
		Results: []*result{
			{ID: "a", Verdict: conforms}, {ID: "b", Verdict: conforms},
			{ID: "c", Verdict: deviates, Severity: stop, Findings: []finding{{Severity: stop, Text: "x"}}},
			{ID: "h", Verdict: deviates, Severity: silent, Findings: []finding{{Severity: silent, Text: "z"}}},
			{ID: "d", Verdict: differs, Findings: []finding{{Severity: difference, Text: "y"}}},
			{ID: "e", Verdict: skipped, Error: "needs --versions-bucket"},
			{ID: "f", Verdict: skipped, Error: "not judged, the store answers the listing with a server error: 500 InternalError"},
			{ID: "g", Verdict: failed, Error: "429 TooManyRequests"},
		}}
	got := renderReceipt(t, rc)
	for _, want := range []string{
		"2 deviations, 1 of them silent; 1 difference; 2 skipped; 1 could not be judged (error); 2 of 8 checks conform.",
		"- Checks: conforms 2, deviates 2, differs 1, skipped 2, error 1\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the report lacks %q:\n%s", want, got)
		}
	}
	for _, l := range legend {
		if want := "- **" + l.term + "**: " + l.meaning + "\n"; !strings.Contains(got, want) {
			t.Errorf("the report's legend lacks %q:\n%s", want, got)
		}
	}
	if !strings.Contains(got, "not judged") {
		t.Errorf("the legend does not say what a skipped check that was not judged is:\n%s", got)
	}
}

// TestEstablishedDeviationNamesItsRule: a check whose own rule is only
// established can still break a documented one (Ceph RGW answers the
// prefix that is not UTF-8 with a listing that is not XML). The finding
// names that rule and its page, and the report says so beside it, instead
// of a basis that allows only a difference beside a deviation.
func TestEstablishedDeviationNamesItsRule(t *testing.T) {
	e := newEnv(t, quirks{rawEchoes: true})
	res := e.check(t, "prefix-invalid-utf8")
	lead := res.lead()
	if res.Verdict != deviates || res.Severity != stop || lead == nil || lead.Rule != ruleEncodedList.text || lead.Doc != docListV2 || lead.Impact != ruleEncodedList.impact[stop] {
		t.Fatalf("got %s %+v, want deviates stop naming the encoding rule", outcome(res), res.Findings)
	}
	if !strings.Contains(lead.Text, "asked with encoding-type=url is not XML: <Prefix>") {
		t.Errorf("the finding does not say the request asked for encoding-type=url: %q", lead.Text)
	}
	got := renderReceipt(t, &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com", Region: "r", Bucket: "b",
		Prefix: e.r.root, Completed: true, Results: []*result{res}})
	for _, want := range []string{
		"This breaks a rule documented on [ListObjectsV2](" + docListV2 + "): the request asks for encoding-type=url",
		"| [`prefix-invalid-utf8`](#prefix-invalid-utf8) | deviates stop | A strict XML parser",
		"Expected (expected from the documentation): the request asks for encoding-type=url",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the report lacks %q:\n%s", want, got)
		}
	}
	e.cleanup(t)
}

// TestLeadIsTheWorstFinding: a check's verdict comes from its worst
// finding, and so do the summary's first finding and impact and the
// evidence, whatever came first (Tigris's token-resume: a repeated token,
// then keys missing).
func TestLeadIsTheWorstFinding(t *testing.T) {
	res := &result{ID: "token-resume", Rule: "r", Basis: documented, Doc: docListV2, Verdict: deviates, Severity: silent,
		Findings: []finding{{Severity: stop, Text: "page 9 returns a continuation token already followed", Impact: "stops"},
			{Severity: silent, Text: "tokens at max-keys 2: 8 missing", Impact: "omits"}}}
	if lead := res.lead(); lead == nil || lead.Severity != silent {
		t.Fatalf("lead %+v, want the silent finding", lead)
	}
	got := renderReceipt(t, &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com", Region: "r", Bucket: "b",
		Prefix: "p/", Completed: true, Results: []*result{res}})
	for _, want := range []string{"| deviates silent | omits | tokens at max-keys 2: 8 missing |", "Impact: omits",
		"1. **deviates silent**: tokens at max-keys 2: 8 missing", "2. **deviates stop**: page 9", "Actual: tokens at max-keys 2: 8 missing"} {
		if !strings.Contains(got, want) {
			t.Errorf("the report lacks %q:\n%s", want, got)
		}
	}
}

// TestReportEvidenceWhole: the evidence for the first finding shows each
// exchange it cites, its markup indented, however late the exchange: a
// long body its first entries, the entries the finding names whole, and
// what follows them, never cut inside an element. The list of every exchange holds every one,
// a line each, with its body only where another finding cites it; a
// section lists at most shownFindings findings, the receipt the rest.
func TestReportEvidenceWhole(t *testing.T) {
	var es []exchange
	for i := range 30 {
		es = append(es, exchange{Method: "GET", Query: "list-type=2&max-keys=1&n=" + strings.Repeat("x", i), Status: 200,
			Body: "<ListBucketResult>" + strings.Repeat("<Contents><Key>k</Key></Contents>", 60) + "</ListBucketResult>"})
	}
	es[27].Body = "<ListBucketResult>" + strings.Repeat("<Contents><Key>k</Key></Contents>", 60) +
		"<CommonPrefixes><Prefix>p/delimiter-start-after/g/</Prefix></CommonPrefixes><KeyCount>61</KeyCount></ListBucketResult>"
	res := &result{ID: "delimiter-start-after", Rule: "r", Basis: documented, Doc: docListV2, Verdict: deviates, Severity: stop, Exchanges: es,
		Findings: []finding{{Severity: stop, Text: `start-after "g/" returns "g/", not after it`, Impact: "stops", Exchanges: []int{27}}}}
	for i := range shownFindings + 4 {
		res.Findings = append(res.Findings, finding{Severity: minor, Text: fmt.Sprintf("minor %d", i), Exchanges: []int{2}})
	}
	got := renderReceipt(t, &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com", Region: "r", Bucket: "b",
		Prefix: "p/", Completed: true, Results: []*result{res}})
	evidence, details, _ := strings.Cut(got, "<details>")
	for _, want := range []string{"Exchange 28, the request as sent:", "  <Contents>\n    <Key>k</Key>\n  </Contents>\n… 171 lines omitted …\n",
		"  <CommonPrefixes>\n    <Prefix>p/delimiter-start-after/g/</Prefix>\n  </CommonPrefixes>\n  <KeyCount>61</KeyCount>\n</ListBucketResult>"} {
		if !strings.Contains(evidence, want) {
			t.Errorf("the evidence lacks %q:\n%s", want, evidence)
		}
	}
	if !strings.Contains(details, "30: GET") || strings.Contains(details, "<Prefix>p/delimiter-start-after/g/</Prefix>") {
		t.Errorf("the list of exchanges lacks the last one, or repeats the body the evidence shows:\n%s", details)
	}
	if !strings.Contains(details, "\n3: GET /?list-type=2&max-keys=1&n=xx -> 200: <ListBucketResult>") {
		t.Errorf("an exchange another finding cites lacks its body:\n%s", details)
	}
	if !strings.Contains(evidence, fmt.Sprintf("%d. … and 5 more findings; the receipt holds every one.\n", shownFindings+1)) || strings.Contains(evidence, fmt.Sprintf("minor %d (", shownFindings-1)) {
		t.Errorf("the findings are not cut at %d:\n%s", shownFindings, evidence)
	}
	if !strings.Contains(details, "\n1: GET /?list-type=2&max-keys=1&n= -> 200\n") || !strings.Contains(details, "the receipt holds every body") {
		t.Errorf("an exchange no finding cites shows its body, or the receipt is not named:\n%s", details)
	}
}

// TestReportSkippedOnOneLine: checks that were skipped get a line for
// each cause, the store's apart from the run's, grouped by why, and no
// section.
func TestReportSkippedOnOneLine(t *testing.T) {
	var results []*result
	for _, id := range []string{"versions-order", "versions-interleave", "versions-latest"} {
		results = append(results, &result{ID: id, Verdict: skipped, SkippedBy: skippedByRun, Error: "needs --versions-bucket"})
	}
	results = append(results, &result{ID: "long-key-bounds", Verdict: skipped, SkippedBy: skippedByStore, Error: "the store refuses fixture keys the check needs: x"})
	got := renderReceipt(t, &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com", Region: "r", Bucket: "b",
		Prefix: "p/", Completed: true, Results: results})
	for _, want := range []string{"Skipped, as the store refused fixture keys or its answers judged nothing: `long-key-bounds` (the store refuses fixture keys the check needs: x).\n",
		"Skipped, as the run lacked what the check needs: `versions-order`, `versions-interleave`, `versions-latest` (needs --versions-bucket).\n"} {
		if !strings.Contains(got, want) {
			t.Errorf("the report lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "## versions-order") {
		t.Errorf("a skipped check has a section:\n%s", got)
	}
}

// TestReportReproduce: a finding is reproduced by a run that keeps the
// check's fixture, its request as a curl command signed with SigV4 under
// that run's prefix (its headers and body as sent, a value from an earlier
// answer as a variable), and the cleanup of that run; the command repeats
// the request as recorded once the shell expands it.
func TestReportReproduce(t *testing.T) {
	const root = "swath-s3check/20261129T120000Z-beef/"
	es := []exchange{
		{Method: "PUT", Key: root + "conditional-put/c", Headers: map[string]string{"If-None-Match": "*"}, RequestBody: "If-None-Match: * on an existing key", Status: 200},
		{Method: "GET", Query: "list-type=2&encoding-type=url&prefix=" + escape(root+"t/", false) + "&continuation-token=abc%2B", Status: 200, Body: "<ListBucketResult/>"},
	}
	rc := &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com", Region: "r", Bucket: "b", Prefix: root, Completed: true,
		Config: runConfig{Seed: defaultSeed}, Results: []*result{
			{ID: "conditional-put", Group: writesGroup, Rule: "r", Basis: documented, Doc: docPutObject, Verdict: deviates, Severity: silent, Exchanges: es[:1],
				Findings: []finding{{Severity: silent, Text: "written", Impact: "overwrites", Exchanges: []int{0}}}},
			{ID: "token-resume", Group: pagesGroup, Rule: "r", Basis: documented, Doc: docListV2, Verdict: deviates, Severity: stop, Exchanges: es[1:],
				Findings: []finding{{Severity: stop, Text: "repeated", Impact: "stops", Exchanges: []int{0}}}},
		}}
	got := renderReceipt(t, rc)
	put := `curl --aws-sigv4 aws:amz:r:s3 --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" -X PUT -H 'If-None-Match: *' --data-binary 'If-None-Match: * on an existing key' "https://s3.example.com/b/${ROOT}conditional-put/c"`
	list := `curl --aws-sigv4 aws:amz:r:s3 --user "$AWS_ACCESS_KEY_ID:$AWS_SECRET_ACCESS_KEY" "https://s3.example.com/b/?list-type=2&encoding-type=url&prefix=${ROOT//\//%2F}t%2F&continuation-token=${TOKEN}"`
	for _, want := range []string{
		"swath-s3check run --endpoint https://s3.example.com --region r --bucket b --only conditional-put --keep --journal conditional-put.journal\n",
		"ROOT='the prefix the run prints'\n", put + "\n",
		"swath-s3check cleanup --endpoint https://s3.example.com --region r --bucket b conditional-put.journal\n",
		"TOKEN='the continuation-token the page before this one answers, URL-encoded'\n", list + "\n",
	} {
		if !strings.Contains(got, want) {
			t.Errorf("the report lacks %q:\n%s", want, got)
		}
	}
	if strings.Contains(got, "go run") || strings.Contains(got, "aws s3api") {
		t.Errorf("the report names another way to run:\n%s", got)
	}
	bash, err := exec.LookPath("bash")
	if err != nil {
		t.Skip("no bash to expand the command")
	}
	const fresh = "swath-s3check/20261130T090000Z-0123456789abcdef/"
	for cmd, want := range map[string]string{put: "https://s3.example.com/b/" + fresh + "conditional-put/c",
		list: "https://s3.example.com/b/?list-type=2&encoding-type=url&prefix=" + escape(fresh+"t/", false) + "&continuation-token=t%2B"} {
		_, u, _ := strings.Cut(cmd, ` "https`)
		out, err := exec.Command(bash, "-c", `ROOT=`+fresh+` TOKEN=t%2B; printf %s "https`+u).Output()
		if err != nil || string(out) != want {
			t.Errorf("%s expands to %q (%v), want %q", cmd, out, err, want)
		}
	}
}

// TestIndentXML: a body's markup is indented, each element that holds
// only text on one line, and only whitespace between tags changes: a body
// that is not XML 1.0 (a raw control character) keeps every byte.
func TestIndentXML(t *testing.T) {
	body := "<?xml version=\"1.0\"?><R><A>x</A><B><K>k\x01</K><E></E></B><C/>\n<D>y</D></R>"
	want := []string{`<?xml version="1.0"?>`, "<R>", "  <A>x</A>", "  <B>", "    <K>k\x01</K>", "    <E></E>", "  </B>", "  <C/>", "  <D>y</D>", "</R>"}
	if got := indentXML(body); !slices.Equal(got, want) {
		t.Errorf("indentXML:\n%q\nwant\n%q", got, want)
	}
	if got := indentXML("not markup <x>"); !slices.Equal(got, []string{"not markup <x>"}) {
		t.Errorf("a body that is not markup: %q", got)
	}
	if got := strings.Join(indentXML("<a><b>1</b><c"), ""); got != "<a>  <b>1</b>  <c" {
		t.Errorf("a body cut inside a tag: %q", got)
	}
}

// TestReportOfARunThatEndedEarly: a run whose preflight failed judged no
// check; its report says so in the headline, with why, instead of being
// refused. A cleanup that could not run is named in the headline and in
// the run's particulars.
func TestReportOfARunThatEndedEarly(t *testing.T) {
	rc := &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com", Region: "r", Bucket: "b",
		Prefix: "swath-s3check/20261129T120000Z-beef/", Stopped: "the preflight failed: bucket b: a PUT under the run's prefix answers 403 AccessDenied",
		Cleanup: cleaned{State: cleanedUp}}
	got := renderReceipt(t, rc)
	for _, want := range []string{"and judged no check: the preflight failed: bucket b: a PUT", "No check ran."} {
		if !strings.Contains(got, want) {
			t.Errorf("the report lacks %q:\n%s", want, got)
		}
	}
	rc.Completed, rc.Stopped = true, ""
	rc.Results = []*result{{ID: "order-prefix-key", Verdict: conforms}}
	rc.Cleanup = cleaned{State: cleanupNotRun, Left: []string{"the journal could not be read back: permission denied"}}
	got = renderReceipt(t, rc)
	for _, want := range []string{"The cleanup did not run, so the store may still hold everything the run wrote",
		"- Cleanup: did not run (the journal could not be read back: permission denied)"} {
		if !strings.Contains(got, want) {
			t.Errorf("the report lacks %q:\n%s", want, got)
		}
	}
}

// reportCommand matches a command a report gives: a line of a shell block,
// or inline code.
var reportCommand = regexp.MustCompile("(?m)^swath-s3check (.*)$|`swath-s3check ([^`]*)`")

// TestReportCommandsParse: every swath-s3check command a report gives, to
// reproduce a finding, clean up after it or repeat the run in any of its
// modes, is one the command line accepts: it parses with the commands'
// own flag sets. Nothing is run.
func TestReportCommandsParse(t *testing.T) {
	golden, err := os.ReadFile("testdata/report.golden") // the renderer's output, as TestReportGolden keeps it
	if err != nil {
		t.Fatal(err)
	}
	reports := []string{string(golden)}
	for _, c := range []runConfig{
		{Seed: 7, Mode: modePlant, Only: []string{"order-prefix-key"}, Timeout: "5s"},
		{Seed: defaultSeed, Mode: modeJudge, Journal: "plant.journal", Costly: true},
		{Seed: defaultSeed, Mode: modeJudge, VirtualHost: true, Anonymous: true, Skip: []string{"versions"}},
	} {
		reports = append(reports, renderReceipt(t, &receipt{Tool: "swath-s3check", Started: nowForTest, Endpoint: "https://s3.example.com", Region: "r",
			Bucket: "b", Versions: "v", Prefix: "swath-s3check/20261129T120000Z-beef/", Target: "My Store", Config: c, Completed: true,
			Results: []*result{{ID: "order-prefix-key", Verdict: conforms}}}))
	}
	seen := map[string]bool{}
	for _, r := range reports {
		for _, m := range reportCommand.FindAllStringSubmatch(r, -1) {
			args := shellWords(t, m[1]+m[2])
			var errs bytes.Buffer
			if inv, _ := parseCommand(args, io.Discard, &errs); inv == nil {
				t.Errorf("the report's %q does not parse: %s", m[0], errs.String())
				continue
			}
			seen[strings.Join(args[:1], "")] = true
		}
	}
	for _, cmd := range []string{"run", "cleanup", "fixture"} {
		if !seen[cmd] {
			t.Errorf("no %s command in the reports: the test reads none", cmd)
		}
	}
}

// TestReportEvidenceBounded: on a store whose listings are long (UTF-16
// order, and order-random's 500 keys), each check's evidence fits a
// screenful or two and the report of its three non-conforming checks stays
// short, while every entry the first finding names, in each answer the
// evidence shows, is shown: the proof is never what is left out.
func TestReportEvidenceBounded(t *testing.T) {
	t.Parallel()
	rc := fakeReceipt(runOnFake(t, quirks{utf16Order: true, r2Dots: true}, true))
	got := renderReceipt(t, rc)
	if n := strings.Count(got, "\n"); n > 500 {
		t.Errorf("the report is %d lines", n)
	}
	named := 0
	for _, res := range rc.Results {
		lead := res.lead()
		if res.Verdict != deviates && res.Verdict != differs || lead == nil {
			continue
		}
		_, section, _ := strings.Cut(got, "\n## "+res.ID+"\n")
		_, evidence, _ := strings.Cut(section, "### Evidence for the first finding")
		evidence, _, _ = strings.Cut(evidence, "### How to reproduce")
		if n := strings.Count(evidence, "\n"); n > 120 {
			t.Errorf("%s: the evidence is %d lines", res.ID, n)
		}
		fc := focusOf(rc, res, lead)
		for _, i := range fc.exchanges(res, lead.Exchanges, lead.Expected) {
			lines := indentXML(bodyText(res.Exchanges[i]))
			for _, b := range fc.entries(lines) {
				if !b.named {
					continue
				}
				named++
				var shown []string
				for _, l := range lines[b.first : b.last+1] {
					shown = append(shown, printable(l))
				}
				if block := strings.Join(shown, "\n"); !strings.Contains(evidence, block) {
					t.Errorf("%s: exchange %d's entry the finding names is not shown:\n%s", res.ID, i+1, block)
				}
			}
		}
	}
	if named == 0 {
		t.Error("no answer shown holds an entry a finding names: the test proves nothing")
	}
}
