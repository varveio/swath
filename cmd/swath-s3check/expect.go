// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"cmp"
	"encoding/json"
	"errors"
	"fmt"
	"io"
	"os"
	"slices"
	"strings"
)

// expectations are what a store is expected to answer: for each check
// not expected to conform, its verdict and, for a deviation, its worst
// severity. A check not listed is expected to conform. They are per check:
// a second finding of the same severity in a check changes nothing.
//
// The file holds a line a check, its id, its verdict and, for deviates,
// its severity; "#" starts a comment:
//
//	# MinIO, the image scripts/ci/s3check-local.sh pins
//	start-after-in-folder  deviates silent  # a start-after inside a folder
//	key-charset            differs
//	long-key-bounds        skipped          # the store refuses 1,024-byte keys
type expectations struct {
	path string
	want map[string]expectation
}

// expectation is a check's outcome as an expectation names it.
type expectation struct {
	verdict  verdict
	severity severity // deviates only
}

func (x expectation) String() string {
	if x.verdict == deviates {
		return string(x.verdict) + " " + string(x.severity)
	}
	return string(x.verdict)
}

// outcomeOf is r's outcome as an expectation names it.
func outcomeOf(r *result) expectation {
	if r.Verdict == deviates {
		return expectation{deviates, r.Severity}
	}
	return expectation{verdict: r.Verdict}
}

// readExpectations reads the expectations file at path. A check it names
// must be one of checks, once; a line that does not read is an error
// naming it.
func readExpectations(path string, checks []check) (*expectations, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	e := &expectations{path: path, want: map[string]expectation{}}
	for i, line := range strings.Split(string(b), "\n") {
		text, _, _ := strings.Cut(line, "#")
		words := strings.Fields(text)
		if len(words) == 0 {
			continue
		}
		id := words[0]
		x, err := parseExpectation(words[1:])
		switch _, seen := e.want[id]; {
		case !slices.ContainsFunc(checks, func(c check) bool { return c.id == id }):
			err = fmt.Errorf("no check %q ('%s list' shows them)", id, name)
		case seen:
			err = fmt.Errorf("%s is listed twice", id)
		}
		if err != nil {
			return nil, fmt.Errorf("%s, line %d: %w", path, i+1, err)
		}
		e.want[id] = x
	}
	return e, nil
}

// parseExpectation reads what follows a check's id: deviates and a
// severity, differs or skipped.
func parseExpectation(words []string) (expectation, error) {
	v := verdict(strings.Join(words, " "))
	switch {
	case len(words) == 2 && verdict(words[0]) == deviates && rank(severity(words[1])) > 0:
		return expectation{deviates, severity(words[1])}, nil
	case len(words) == 1 && (v == differs || v == skipped):
		return expectation{verdict: v}, nil
	case v == conforms:
		return expectation{}, errors.New("a check not listed is expected to conform: leave it out")
	case v == "":
		return expectation{}, errors.New("no verdict: give deviates silent, deviates stop, deviates minor, differs or skipped")
	}
	return expectation{}, fmt.Errorf("%q: give deviates silent, deviates stop, deviates minor, differs or skipped", v)
}

// judge is how r compares with its expectation: whether it counts (a
// check that erred or planted, or was skipped for what the run lacks,
// neither matches nor mismatches), what was expected, and, when it does
// not match, how it changed.
func (e *expectations) judge(r *result) (counts bool, want expectation, change string) {
	if r.Verdict == failed || r.Verdict == planted || r.Verdict == skipped && r.SkippedBy != skippedByStore {
		return false, expectation{}, ""
	}
	want, got := e.want[r.ID], outcomeOf(r)
	if want.verdict == "" {
		want.verdict = conforms
	}
	switch {
	case got == want:
		return true, want, ""
	case want.verdict == conforms:
		return true, want, fmt.Sprintf("regressed (now %s)", got)
	case got.verdict == conforms:
		return true, want, "fixed (now conforms)"
	}
	return true, want, fmt.Sprintf("changed (%s, expected %s)", got, want)
}

// compare is a line for each check of results that does not answer as
// expected, labelled with how it changed: none when every one does.
// Checks that did not run are not compared.
func (e *expectations) compare(results []*result) []string {
	var out []string
	for _, r := range results {
		if _, _, change := e.judge(r); change != "" {
			out = append(out, change+": "+r.ID)
		}
	}
	return out
}

// report prints how results compare with the expectations, and reports
// whether they match.
func (e *expectations) report(w io.Writer, results []*result) bool {
	fmt.Fprintf(w, "against expectations (%s):\n", e.path)
	if lines := e.compare(results); len(lines) > 0 {
		for _, l := range lines {
			fmt.Fprintln(w, "  "+l)
		}
		return false
	}
	known := 0
	for _, r := range results {
		if counts, want, _ := e.judge(r); counts && want.verdict != conforms {
			known++
		}
	}
	fmt.Fprintf(w, "  expectations matched; %d known deviations remain\n", known)
	return true
}

// writeExpectations writes the expectations that rc's outcomes meet: a
// line a check that did not conform, in the catalog's order, a header
// naming the run. It refuses a receipt of a run that erred (a check not
// judged, a failed preflight) or did not complete, which says nothing
// about some checks; objects the cleanup left do not change the outcomes.
func writeExpectations(w io.Writer, rc *receipt) error {
	switch {
	case rc.Error != "":
		return fmt.Errorf("the run erred: %s", rc.Error)
	case rc.Interrupted:
		return errors.New("the run did not complete: it was interrupted")
	case len(rc.Results) == 0:
		return errors.New("the run judged no check")
	}
	order := map[string]int{}
	for i, c := range catalog(defaultSeed) {
		order[c.id] = i
	}
	var lines []*result
	for _, r := range rc.Results {
		switch _, known := order[r.ID]; {
		case !known:
			return fmt.Errorf("no check %q in this build's catalog", r.ID)
		case r.Verdict == failed || r.Error != "" && r.Verdict != skipped:
			return fmt.Errorf("the run erred: %s could not be judged: %s", r.ID, r.Error)
		case r.Verdict == planted:
			return errors.New("the run planted fixtures and judged none")
		case r.Verdict == conforms, r.Verdict == skipped && r.SkippedBy != skippedByStore:
		default:
			lines = append(lines, r)
		}
	}
	slices.SortFunc(lines, func(a, b *result) int { return order[a.ID] - order[b.ID] })
	width := 0
	for _, r := range lines {
		width = max(width, len(r.ID))
	}
	var b strings.Builder
	fmt.Fprintf(&b, "# %s, %s %s, %s\n", cmp.Or(rc.Target, rc.Endpoint), rc.Tool, rc.Version, rc.Started.UTC().Format("2006-01-02"))
	for _, r := range lines {
		fmt.Fprintf(&b, "%-*s  %s\n", width, r.ID, outcomeOf(r))
	}
	_, err := io.WriteString(w, b.String())
	return err
}

// readReceipt reads a receipt file.
func readReceipt(path string) (*receipt, error) {
	b, err := os.ReadFile(path)
	if err != nil {
		return nil, err
	}
	var rc receipt
	if err := json.Unmarshal(b, &rc); err != nil {
		return nil, fmt.Errorf("%s: %w", path, err)
	}
	if slices.Contains(rc.Results, nil) {
		return nil, fmt.Errorf("%s: not a receipt: a result is null", path)
	}
	return &rc, nil
}

// expectCommand is expect RECEIPT, and expect --check FILE RECEIPT.
func expectCommand(o *options, args []string, stdout, stderr io.Writer) int {
	var exp *expectations
	var err error
	if o.expect != "" {
		if exp, err = readExpectations(o.expect, catalog(defaultSeed)); err != nil {
			return fail(stderr, err)
		}
	}
	rc, err := readReceipt(args[0])
	if err != nil {
		return fail(stderr, err)
	}
	if exp == nil {
		if err := writeExpectations(stdout, rc); err != nil {
			return fail(stderr, fmt.Errorf("%s: %w", args[0], err))
		}
		return 0
	}
	matched := exp.report(stdout, rc.Results)
	switch {
	case rc.Error != "":
		return fail(stderr, fmt.Errorf("%s: the run erred: %s", args[0], rc.Error))
	case exit(rc.Results, rc.Leftovers, rc.Interrupted) == 2:
		return fail(stderr, fmt.Errorf("%s: the run erred: a check not judged, the run interrupted, or a cleanup that left objects", args[0]))
	case !matched:
		return 1
	}
	return 0
}
