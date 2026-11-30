// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"bytes"
	"encoding/xml"
	"io"
	"strings"
	"testing"
)

// readSuite is a JUnit report as its consumers read it (Jenkins, GitLab,
// the GitHub reporters): the element and attribute names they look for.
type readSuite struct {
	XMLName  xml.Name `xml:"testsuite"`
	Tests    string   `xml:"tests,attr"`
	Failures string   `xml:"failures,attr"`
	Errors   string   `xml:"errors,attr"`
	Skipped  string   `xml:"skipped,attr"`
	Time     string   `xml:"time,attr"`
	Cases    []struct {
		Name      string    `xml:"name,attr"`
		Classname string    `xml:"classname,attr"`
		Time      string    `xml:"time,attr"`
		Failure   *readText `xml:"failure"`
		Error     *readText `xml:"error"`
		Skipped   *readText `xml:"skipped"`
		SystemOut string    `xml:"system-out"`
	} `xml:"testcase"`
}

type readText struct {
	Message string `xml:"message,attr"`
	Type    string `xml:"type,attr"`
	Text    string `xml:",chardata"`
}

// parseJUnit writes rc's report and reads it back, strictly, as a
// consumer does: a case by name, as "kind type: message | text".
func parseJUnit(t *testing.T, rc *receipt, exp *expectations) (readSuite, map[string]string) {
	t.Helper()
	var b bytes.Buffer
	if err := writeJUnit(&b, rc, exp); err != nil {
		t.Fatal(err)
	}
	if !strings.HasPrefix(b.String(), xml.Header) {
		t.Errorf("no XML declaration:\n%s", b.String())
	}
	d := xml.NewDecoder(bytes.NewReader(b.Bytes()))
	d.Strict = true
	for {
		if _, err := d.Token(); err == io.EOF {
			break
		} else if err != nil {
			t.Fatalf("not XML: %v\n%s", err, b.String())
		}
	}
	var s readSuite
	if err := xml.Unmarshal(b.Bytes(), &s); err != nil {
		t.Fatalf("%v\n%s", err, b.String())
	}
	cases := map[string]string{}
	for _, c := range s.Cases {
		if c.Time == "" || c.Classname == "" {
			t.Errorf("%s: time %q, classname %q", c.Name, c.Time, c.Classname)
		}
		line := "passed"
		for kind, x := range map[string]*readText{"failure": c.Failure, "error": c.Error, "skipped": c.Skipped} {
			if x != nil {
				line = kind + " " + x.Type + ": " + x.Message + " | " + x.Text
			}
		}
		if c.SystemOut != "" {
			line += " | out: " + c.SystemOut
		}
		cases[c.Classname+"/"+c.Name] = line
	}
	return s, cases
}

// TestJUnit: one case a check, its group as its class: conforms passes,
// deviates fails with its first finding as the message and every finding
// as the text, differs passes with its findings as output, skipped is
// skipped with why, a check that could not be judged is an error. What XML
// 1.0 cannot carry is written as a visible escape. A cleanup that left
// objects, or a run interrupted, is the __run__ case's error.
func TestJUnit(t *testing.T) {
	rc := &receipt{Started: nowForTest, Target: "Store", Endpoint: "http://e", Stopped: "interrupted: the checks after the last result were not run",
		Cleanup: cleaned{State: cleanupLeft, Left: []string{`bucket "k\x01": still listed`}},
		Results: grouped(
			&result{ID: "order-prefix-key", Verdict: conforms, Seconds: 0.25},
			&result{ID: "token-resume", Verdict: deviates, Severity: silent, Seconds: 1.5, Findings: []finding{
				{Severity: stop, Text: "token \uFFFE then \xff", Rule: "a truncated page has a token"},
				{Severity: silent, Text: "key \"a\x01\" missing"}}},
			&result{ID: "key-charset", Verdict: differs, Findings: []finding{{Severity: difference, Text: "stores NUL"}}},
			&result{ID: "versions-order", Verdict: skipped, SkippedBy: skippedByRun, Error: "needs --versions-bucket"},
			&result{ID: "long-key-bounds", Verdict: skipped, SkippedBy: skippedByStore, Error: "the store refuses fixture keys"},
			&result{ID: "metadata", Verdict: failed, Error: "500 InternalError"},
			&result{ID: "page-shape", Verdict: deviates, Severity: stop, Findings: []finding{{Severity: stop, Text: "page 2 too long"}}, Error: "then 500"},
		)}
	s, cases := parseJUnit(t, rc, nil)
	if s.Tests != "8" || s.Failures != "1" || s.Errors != "3" || s.Skipped != "2" || s.Time != "1.750" {
		t.Errorf("tests %s, failures %s, errors %s, skipped %s, time %s; want 8, 1, 3, 2, 1.750", s.Tests, s.Failures, s.Errors, s.Skipped, s.Time)
	}
	want := map[string]string{
		"order/order-prefix-key": "passed",
		"pages/token-resume": `failure deviates silent: key "a\x01" missing | deviates stop: token \ufffe then \xff (rule: a truncated page has a token)` +
			"\n" + `deviates silent: key "a\x01" missing`,
		"keys/key-charset":            "passed | out: differs: stores NUL",
		"versions/versions-order":     "skipped skipped: needs --versions-bucket | ",
		"start-after/long-key-bounds": "skipped skipped: the store refuses fixture keys | ",
		"pages/metadata":              "error error: 500 InternalError | error: 500 InternalError",
		"pages/page-shape":            "error error: then 500 | deviates stop: page 2 too long\nerror: then 500",
		"run/__run__": "error run: interrupted: the checks after the last result were not run | interrupted: the checks after the last result were not run\n" +
			"the cleanup could not show 1 entries deleted:\n" + `bucket "k\x01": still listed`,
	}
	for k, w := range want {
		if cases[k] != w {
			t.Errorf("%s:\n  got  %q\n  want %q", k, cases[k], w)
		}
	}
	if len(cases) != len(want) {
		t.Errorf("cases %v", cases)
	}
	for _, c := range s.Cases {
		if c.Name == "token-resume" && c.Time != "1.500" {
			t.Errorf("token-resume took %s, want 1.500", c.Time)
		}
	}
	rc.Completed, rc.Stopped, rc.Cleanup = true, "", cleaned{State: cleanedUp}
	if _, cases := parseJUnit(t, rc, nil); cases["run/__run__"] != "" {
		t.Errorf("a run that went well has a __run__ case: %q", cases["run/__run__"])
	}
	rc.Cleanup = cleaned{State: cleanupNotRun, Left: []string{"the journal could not be read back: permission denied"}}
	if _, cases := parseJUnit(t, rc, nil); !strings.HasPrefix(cases["run/__run__"], "error run: the cleanup did not run: | the cleanup did not run:\nthe journal could not") {
		t.Errorf("a cleanup that did not run: %q", cases["run/__run__"])
	}
	rc.Results, rc.Completed, rc.Stopped, rc.Cleanup = nil, false, "the preflight failed: bucket b: 403 AccessDenied", cleaned{State: cleanedUp}
	if s, cases := parseJUnit(t, rc, nil); s.Tests != "1" || !strings.HasPrefix(cases["run/__run__"], "error run: the preflight failed: bucket b: 403") {
		t.Errorf("a failed preflight: %+v %v", s, cases)
	}
}

// grouped is rs, each in its check's group, as a run records them.
func grouped(rs ...*result) []*result {
	for _, r := range rs {
		for _, c := range catalog(1) {
			if c.id == r.ID {
				r.Group = c.group
			}
		}
	}
	return rs
}

// TestJUnitExpectations: with expectations, an expected outcome is
// skipped as an expected deviation, its findings the text; every outcome
// that is not the expected one fails, an unexpected pass included, so the
// report fails exactly where the run exits 1.
func TestJUnitExpectations(t *testing.T) {
	exp, err := readExpectations(writeTemp(t, "e.expect", "token-resume deviates silent\norder-prefix-key deviates stop\nlong-key-bounds skipped\nversions-order deviates silent\n"), catalog(1))
	if err != nil {
		t.Fatal(err)
	}
	rc := &receipt{Started: nowForTest, Completed: true, Results: grouped(
		&result{ID: "order-prefix-key", Verdict: conforms},
		&result{ID: "token-resume", Verdict: deviates, Severity: silent, Findings: []finding{{Severity: silent, Text: "keys missing"}, {Severity: stop, Text: "token repeats"}}},
		&result{ID: "key-charset", Verdict: differs, Findings: []finding{{Severity: difference, Text: "stores NUL"}}},
		&result{ID: "versions-order", Verdict: skipped, SkippedBy: skippedByRun, Error: "needs --versions-bucket"},
		&result{ID: "long-key-bounds", Verdict: skipped, SkippedBy: skippedByStore, Error: "the store refuses fixture keys"},
		&result{ID: "page-shape", Verdict: conforms},
	)}
	s, cases := parseJUnit(t, rc, exp)
	want := map[string]string{
		"order/order-prefix-key":      "failure unexpected: fixed (now conforms) | ",
		"pages/token-resume":          "skipped expected-deviation: expected deviation; executed: deviates silent | deviates silent: keys missing\ndeviates stop: token repeats",
		"keys/key-charset":            "failure unexpected: regressed (now differs) | differs: stores NUL",
		"versions/versions-order":     "skipped skipped: needs --versions-bucket | ",
		"start-after/long-key-bounds": "skipped expected-deviation: expected deviation; executed: skipped | the store refuses fixture keys",
		"pages/page-shape":            "passed",
	}
	for k, w := range want {
		if cases[k] != w {
			t.Errorf("%s:\n  got  %q\n  want %q", k, cases[k], w)
		}
	}
	if n := len(exp.compare(rc.Results)); s.Failures != "2" || n != 2 {
		t.Errorf("%s failures in the report, %d mismatches", s.Failures, n)
	}
}
