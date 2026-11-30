// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"cmp"
	"encoding/xml"
	"fmt"
	"io"
	"strings"
	"time"
	"unicode/utf8"
)

// The JUnit XML report (--junit): one suite, a case a check, named by its
// id, its group as its class. A check that conforms or differs passes (a
// difference's findings in its output), one that deviates fails, a skipped
// one is skipped, one that could not be judged is an error. With
// expectations, an expected outcome is skipped as an expected deviation
// and every other outcome that is not the expected one fails, so the
// report agrees with the exit status. A case named runCase carries what
// went wrong with the run itself.
type junitSuite struct {
	XMLName    xml.Name        `xml:"testsuite"`
	Name       string          `xml:"name,attr"`
	Tests      int             `xml:"tests,attr"`
	Failures   int             `xml:"failures,attr"`
	Errors     int             `xml:"errors,attr"`
	Skipped    int             `xml:"skipped,attr"`
	Time       string          `xml:"time,attr"`
	Timestamp  string          `xml:"timestamp,attr"`
	Properties []junitProperty `xml:"properties>property"`
	Cases      []junitCase     `xml:"testcase"`
}

type junitProperty struct {
	Name  string `xml:"name,attr"`
	Value string `xml:"value,attr"`
}

type junitCase struct {
	Name      string        `xml:"name,attr"`
	Classname string        `xml:"classname,attr"`
	Time      string        `xml:"time,attr"`
	Failure   *junitOutcome `xml:"failure"`
	Error     *junitOutcome `xml:"error"`
	Skipped   *junitOutcome `xml:"skipped"`
	SystemOut string        `xml:"system-out,omitempty"`
}

// junitOutcome is a failure, an error or a skip: a message, a type and
// the text behind them.
type junitOutcome struct {
	Message string `xml:"message,attr"`
	Type    string `xml:"type,attr"`
	Text    string `xml:",chardata"`
}

// runCase is the case that carries a failed setup or preflight, an
// interruption, or a cleanup that could not show everything deleted.
const runCase = "__run__"

// writeJUnit writes rc's outcomes as a JUnit XML report, compared with
// exp when it is not nil.
func writeJUnit(w io.Writer, rc *receipt, exp *expectations) error {
	s := junitSuite{Name: name, Timestamp: rc.Started.UTC().Format("2006-01-02T15:04:05")}
	for _, p := range [][2]string{{"target", rc.Target}, {"endpoint", rc.Endpoint}, {"version", rc.Version}} {
		if p[1] != "" {
			s.Properties = append(s.Properties, junitProperty{p[0], junitText(p[1])})
		}
	}
	var total time.Duration
	for _, r := range rc.Results {
		total += caseTime(r)
		s.Cases = append(s.Cases, checkCase(r, exp))
	}
	if c, ok := runFailure(rc); ok {
		s.Cases = append(s.Cases, c)
	}
	for _, c := range s.Cases {
		switch {
		case c.Failure != nil:
			s.Failures++
		case c.Error != nil:
			s.Errors++
		case c.Skipped != nil:
			s.Skipped++
		}
	}
	s.Tests, s.Time = len(s.Cases), seconds(total)
	b, err := xml.MarshalIndent(s, "", "  ")
	if err != nil {
		return err
	}
	_, err = fmt.Fprintf(w, "%s%s\n", xml.Header, b)
	return err
}

// checkCase is r's case.
func checkCase(r *result, exp *expectations) junitCase {
	c := junitCase{Name: junitText(r.ID), Classname: cmp.Or(string(r.Group), "checks"), Time: seconds(caseTime(r))}
	lines := findingLines(r)
	first := ""
	if lead := r.lead(); lead != nil {
		first = lead.Text
	}
	text := junitText(strings.Join(lines, "\n"))
	outcome := func(message, typ, text string) *junitOutcome {
		return &junitOutcome{junitText(message), typ, text}
	}
	if r.Verdict == failed || r.Error != "" && r.Verdict != skipped {
		c.Error = outcome(r.Error, string(failed), junitText(strings.Join(append(lines, "error: "+r.Error), "\n")))
		return c
	}
	if exp != nil {
		switch counts, want, change := exp.judge(r); {
		case counts && change != "":
			c.Failure = outcome(change, "unexpected", text)
			return c
		case counts && want.verdict != conforms:
			c.Skipped = outcome("expected deviation; executed: "+outcomeOf(r).String(), "expected-deviation", cmp.Or(text, junitText(r.Error)))
			return c
		}
	}
	switch r.Verdict {
	case deviates:
		c.Failure = outcome(first, outcomeOf(r).String(), text)
	case skipped, planted:
		c.Skipped = outcome(cmp.Or(r.Error, string(r.Verdict)), string(skipped), "")
		c.SystemOut = text
	default: // a difference's findings, or what a check that conformed could not judge
		c.SystemOut = text
	}
	return c
}

// runFailure is runCase, failed by what went wrong with rc's run, if
// anything did.
func runFailure(rc *receipt) (junitCase, bool) {
	var lines []string
	if !rc.Completed {
		lines = append(lines, rc.Stopped)
	}
	switch c := rc.Cleanup; c.State {
	case cleanupLeft:
		lines = append(lines, fmt.Sprintf("the cleanup could not show %d entries deleted:", len(c.Left)))
		lines = append(lines, c.Left...)
	case cleanupNotRun:
		lines = append(lines, "the cleanup did not run:")
		lines = append(lines, c.Left...)
	}
	if len(lines) == 0 {
		return junitCase{}, false
	}
	return junitCase{Name: runCase, Classname: "run", Time: seconds(0),
		Error: &junitOutcome{junitText(lines[0]), "run", junitText(strings.Join(lines, "\n"))}}, true
}

// findingLines is r's findings, a line each: its kind, its text and, for
// a finding against a rule that is not the check's own, that rule.
func findingLines(r *result) []string {
	out := make([]string, 0, len(r.Findings))
	for _, f := range r.Findings {
		line := kindOf(f.Severity) + ": " + f.Text
		if f.Rule != "" {
			line += " (rule: " + f.Rule + ")"
		}
		out = append(out, line)
	}
	return out
}

// caseTime is how long r's check took.
func caseTime(r *result) time.Duration { return time.Duration(r.Seconds * float64(time.Second)) }

// seconds is d as JUnit gives a time: seconds, to the millisecond.
func seconds(d time.Duration) string { return fmt.Sprintf("%.3f", d.Seconds()) }

// junitText is s with what XML 1.0 cannot carry written as a visible escape
// (\x01, ￾), not dropped: a C0 control or a byte that is not UTF-8
// as \xNN, any other character XML refuses as \uNNNN.
func junitText(s string) string {
	var b strings.Builder
	for i := 0; i < len(s); {
		r, size := utf8.DecodeRuneInString(s[i:])
		switch {
		case r == utf8.RuneError && size == 1, !xmlChar(r) && r < 0x80:
			fmt.Fprintf(&b, `\x%02x`, s[i])
		case !xmlChar(r):
			fmt.Fprintf(&b, `\u%04x`, r)
		default:
			b.WriteString(s[i : i+size])
		}
		i += size
	}
	return b.String()
}
