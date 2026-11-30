// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"io"
	"os"
	"path/filepath"
	"slices"
	"strings"
	"testing"
)

// writeTemp writes content to a file name in a fresh directory.
func writeTemp(t *testing.T, name, content string) string {
	t.Helper()
	p := filepath.Join(t.TempDir(), name)
	if err := os.WriteFile(p, []byte(content), 0o600); err != nil {
		t.Fatal(err)
	}
	return p
}

// TestReadExpectations: the file holds a line a check, comments and blank
// lines aside, CRLF or LF; a line that does not read is an error naming
// the file, the line and why.
func TestReadExpectations(t *testing.T) {
	p := writeTemp(t, "ok.expect", "# a store\r\n\r\nkey-charset   differs   # refuses NUL\r\n  token-resume deviates stop\r\nlong-key-bounds skipped\r\n")
	exp, err := readExpectations(p, catalog(1))
	want := map[string]expectation{"key-charset": {verdict: differs}, "token-resume": {deviates, stop}, "long-key-bounds": {verdict: skipped}}
	if err != nil || len(exp.want) != len(want) {
		t.Fatalf("%v, %+v", err, exp)
	}
	for id, x := range want {
		if exp.want[id] != x {
			t.Errorf("%s: %v, want %v", id, exp.want[id], x)
		}
	}
	for _, c := range []struct{ file, want string }{
		{"no-such-check differs\n", `line 1: no check "no-such-check"`},
		{"key-charset differs\n\nkey-charset differs\n", "line 3: key-charset is listed twice"},
		{"key-charset deviates\n", `line 1: "deviates": give deviates silent`},
		{"key-charset deviates loud\n", `line 1: "deviates loud": give`},
		{"key-charset differs silent\n", `line 1: "differs silent": give`},
		{"key-charset skipped now\n", `line 1: "skipped now": give`},
		{"key-charset conforms\n", "line 1: a check not listed is expected to conform"},
		{"# ok\nkey-charset # nothing\n", "line 2: no verdict"},
		{"key-charset error\n", `line 1: "error": give`},
	} {
		p := writeTemp(t, "bad.expect", c.file)
		if _, err := readExpectations(p, catalog(1)); err == nil || !strings.Contains(err.Error(), p+", "+c.want) {
			t.Errorf("%q: %v, want %q", c.file, err, c.want)
		}
	}
	if _, err := readExpectations(filepath.Join(t.TempDir(), "none"), catalog(1)); err == nil {
		t.Error("a missing file reads")
	}
}

// TestCompareExpectations: over the checks that ran, a check answers as
// expected or is named with how it changed: regressed (it was expected to
// conform), fixed (it conforms) or changed. A check skipped for what the
// run lacks, one that erred, and one that did not run are no match and no
// mismatch; a check the store keeps from being judged is.
func TestCompareExpectations(t *testing.T) {
	exp, err := readExpectations(writeTemp(t, "e.expect", `
order-unnormalized     deviates stop
prefix-raw-bytes       deviates silent
nfd-nfc-distinct       skipped
start-after-exclusive  skipped
delimiter-spellings    differs
metadata               deviates silent
versions-order         deviates silent
`), catalog(1))
	if err != nil {
		t.Fatal(err)
	}
	results := []*result{
		{ID: "key-charset", Verdict: conforms},
		{ID: "order-prefix-key", Verdict: deviates, Severity: silent},
		{ID: "order-unnormalized", Verdict: conforms},
		{ID: "prefix-raw-bytes", Verdict: deviates, Severity: stop},
		{ID: "nfd-nfc-distinct", Verdict: skipped, SkippedBy: skippedByStore},
		{ID: "start-after-exclusive", Verdict: skipped, SkippedBy: skippedByRun},
		{ID: "start-after-byte-order", Verdict: skipped, SkippedBy: skippedByRun},
		{ID: "delimiter-spellings", Verdict: differs},
		{ID: "long-key-bounds", Verdict: skipped, SkippedBy: skippedByStore},
		{ID: "token-resume", Verdict: failed, Error: "500"},
		{ID: "metadata", Verdict: deviates, Severity: silent},
		{ID: "page-shape", Verdict: differs},
	}
	want := []string{
		"regressed (now deviates silent): order-prefix-key",
		"fixed (now conforms): order-unnormalized",
		"changed (deviates stop, expected deviates silent): prefix-raw-bytes",
		"regressed (now skipped): long-key-bounds",
		"regressed (now differs): page-shape",
	}
	if got := exp.compare(results); !slices.Equal(got, want) {
		t.Errorf("got\n  %s\nwant\n  %s", strings.Join(got, "\n  "), strings.Join(want, "\n  "))
	}
	var out bytes.Buffer
	if exp.report(&out, results) || !strings.Contains(out.String(), "\n  regressed (now deviates silent): order-prefix-key\n") {
		t.Errorf("the report of a mismatch:\n%s", out.String())
	}
	matching := []*result{results[0], results[4], results[5], results[7], results[9], results[10]}
	out.Reset()
	if !exp.report(&out, matching) || !strings.HasSuffix(out.String(), "  expectations matched; 3 known deviations remain\n") {
		t.Errorf("the report of a match:\n%s", out.String())
	}
}

// TestWriteExpectations: expect RECEIPT prints the expectations the
// receipt meets, in the catalog's order whatever the receipt's, the same
// each time, and they read back and match; it refuses a receipt of a run
// that erred, did not complete, or judged nothing.
func TestWriteExpectations(t *testing.T) {
	rc := &receipt{Tool: "swath-s3check", Version: "1.2.3 (abc)", Started: nowForTest, Target: "Store 9", Endpoint: "http://e", Completed: true,
		Cleanup: cleaned{State: cleanupLeft, Left: []string{"bucket x: left"}}, // the outcomes stand
		Results: []*result{
			{ID: "order-random", Verdict: deviates, Severity: silent, Findings: []finding{{Severity: silent, Text: "keys missing"}}},
			{ID: "key-charset", Verdict: differs},
			{ID: "token-resume", Verdict: conforms},
			{ID: "versions-order", Verdict: skipped, SkippedBy: skippedByRun, Error: "needs --versions-bucket"},
			{ID: "long-key-bounds", Verdict: skipped, SkippedBy: skippedByStore, Error: "the store refuses fixture keys"},
		}}
	want := `# Store 9, swath-s3check 1.2.3 (abc), 2026-11-29
key-charset      differs
long-key-bounds  skipped
order-random     deviates silent
`
	var out bytes.Buffer
	if err := writeExpectations(&out, rc); err != nil || out.String() != want {
		t.Fatalf("%v:\n%s\nwant\n%s", err, out.String(), want)
	}
	exp, err := readExpectations(writeTemp(t, "back.expect", out.String()), catalog(1))
	if err != nil || len(exp.compare(rc.Results)) > 0 {
		t.Errorf("read back: %v, %v", err, exp.compare(rc.Results))
	}
	for _, c := range []struct {
		change func(rc *receipt)
		want   string
	}{
		{func(rc *receipt) { rc.Completed, rc.Stopped = false, "the preflight failed: 403" }, "the run did not complete: the preflight failed: 403"},
		{func(rc *receipt) { rc.Completed, rc.Stopped = false, "interrupted" }, "did not complete: interrupted"},
		{func(rc *receipt) { rc.Results[2].Verdict, rc.Results[2].Error = failed, "500" }, "token-resume could not be judged: 500"},
		{func(rc *receipt) { rc.Results[0].Error = "then 500" }, "order-random could not be judged"},
		{func(rc *receipt) { rc.Results[1].Verdict = planted }, "judged none"},
		{func(rc *receipt) { rc.Results = nil }, "judged no check"},
		{func(rc *receipt) { rc.Results[1].ID = "gone" }, `no check "gone"`},
	} {
		bad := *rc
		bad.Results = nil
		for _, r := range rc.Results {
			copied := *r
			bad.Results = append(bad.Results, &copied)
		}
		c.change(&bad)
		out.Reset()
		if err := writeExpectations(&out, &bad); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%v, want %q; printed %q", err, c.want, out.String())
		}
	}
}

// TestExpectCommand: expect --check FILE RECEIPT compares a written
// receipt with an expectations file, here MinIO's that
// scripts/ci/s3check-local.sh runs with: 0 when every outcome is the
// expected one among the checks that ran, 1 naming each that is not, 2
// when the expectations do not read or the run erred. expect RECEIPT
// prints what --check accepts.
func TestExpectCommand(t *testing.T) {
	file := filepath.Join("..", "..", "scripts", "ci", "s3check-expect", "minio.expect")
	minio, err := readExpectations(file, catalog(1))
	if err != nil {
		t.Fatal(err)
	}
	receiptOf := func(change func(id string, r *result)) string {
		rc := &receipt{Schema: receiptSchema, Tool: "swath-s3check", Started: nowForTest, Completed: true, Cleanup: cleaned{State: cleanedUp}}
		for _, c := range catalog(1) {
			r := &result{ID: c.id, Verdict: conforms}
			if x, ok := minio.want[c.id]; ok {
				r.Verdict, r.Severity = x.verdict, x.severity
				if x.verdict == skipped {
					r.SkippedBy = skippedByStore
				}
			}
			if change != nil {
				change(c.id, r)
			}
			if r.ID != "" {
				rc.Results = append(rc.Results, r)
			}
		}
		p := filepath.Join(t.TempDir(), "minio.json")
		if err := rc.write(p); err != nil {
			t.Fatal(err)
		}
		return p
	}
	for _, c := range []struct {
		name   string
		change func(id string, r *result)
		code   int
		want   string
	}{
		{"as expected", nil, 0, "expectations matched; 5 known deviations remain"},
		{"one more deviates", func(id string, r *result) {
			if id == "token-resume" {
				r.Verdict, r.Severity = deviates, stop
			}
		}, 1, "  regressed (now deviates stop): token-resume\n"},
		{"an expected deviation gone", func(id string, r *result) {
			if id == "delimiter-paginated" {
				r.Verdict, r.Severity = conforms, ""
			}
		}, 1, "  fixed (now conforms): delimiter-paginated\n"},
		{"a severity changed", func(id string, r *result) {
			if id == "order-random" {
				r.Severity = stop
			}
		}, 1, "  changed (deviates stop, expected deviates silent): order-random\n"},
		{"a check not run", func(id string, r *result) {
			if id == "delimiter-paginated" {
				r.ID = ""
			}
		}, 0, "expectations matched; 4 known deviations remain"},
		{"a check the run could not judge", func(id string, r *result) {
			if id == "metadata" {
				r.Verdict, r.Error = failed, "500 InternalError"
			}
		}, 2, "the run erred"},
	} {
		var stdout, stderr bytes.Buffer
		code := run([]string{"expect", receiptOf(c.change), "--check", file}, &stdout, &stderr)
		if code != c.code || !strings.Contains(stdout.String()+stderr.String(), c.want) {
			t.Errorf("%s: exit %d, want %d and %q\n%s%s", c.name, code, c.code, c.want, stdout.String(), stderr.String())
		}
		if c.code == 1 && strings.Count(stdout.String(), "\n  ") != 1 {
			t.Errorf("%s: more than the one change named:\n%s", c.name, stdout.String())
		}
	}
	bad := writeTemp(t, "bad.expect", "metadata deviates\n")
	if code := run([]string{"expect", "--check", bad, receiptOf(nil)}, io.Discard, io.Discard); code != 2 {
		t.Errorf("expectations that do not read: exit %d, want 2", code)
	}
	var printed bytes.Buffer
	if code := run([]string{"expect", receiptOf(nil)}, &printed, io.Discard); code != 0 {
		t.Fatalf("expect RECEIPT: exit %d", code)
	}
	again := writeTemp(t, "again.expect", printed.String())
	if code := run([]string{"expect", "--check", again, receiptOf(nil)}, io.Discard, io.Discard); code != 0 {
		t.Errorf("the printed expectations do not match their own receipt:\n%s", printed.String())
	}
}

// TestExpectFilesRead: every expectations file scripts/ci/s3check-local.sh
// runs with reads against this build's catalog.
func TestExpectFilesRead(t *testing.T) {
	files, err := filepath.Glob(filepath.Join("..", "..", "scripts", "ci", "s3check-expect", "*.expect"))
	if err != nil || len(files) == 0 {
		t.Fatalf("no expectations files: %v", err)
	}
	for _, f := range files {
		if _, err := readExpectations(f, catalog(1)); err != nil {
			t.Error(err)
		}
	}
}
