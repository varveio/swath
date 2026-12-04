// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"io"
	"os"
	"strings"
	"testing"

	"github.com/varveio/swath/docs"
)

// TestExplain: explain says, for every check, its rule, its basis and the
// AWS page of a documented one, what it plants (named from its own
// fixture, so it cannot drift from what runs) and what it asks, and the
// impact of each severity it can find, and a command that runs it alone,
// which the command line accepts.
func TestExplain(t *testing.T) {
	for _, c := range catalog(defaultSeed) {
		var b strings.Builder
		explainCheck(&b, c)
		got := b.String()
		want := []string{c.id, "Rule: " + c.rule + ".", "Basis: " + basisText[c.basis], "Asks: " + c.asks}
		if c.doc != "" {
			want = append(want, "AWS page: "+c.doc)
		}
		for sev, impact := range c.impact {
			want = append(want, kindOf(sev)+": "+impact)
		}
		for _, w := range want {
			if !strings.Contains(got, w) {
				t.Errorf("%s: the explanation lacks %q:\n%s", c.id, w, got)
			}
		}
		if c.asks == "" || len(c.impact) == 0 || strings.Contains(got, "Plants: 0 objects") {
			t.Errorf("%s: no asks, impact or fixture:\n%s", c.id, got)
		}
		_, alone, _ := strings.Cut(got, "Run it alone: "+name+" ")
		inv, _ := parseCommand(strings.Fields(alone), io.Discard, io.Discard)
		if inv == nil {
			t.Errorf("%s: the command that runs it alone, %q, does not parse", c.id, alone)
		} else if sel, err := inv.o.selected(); err != nil || len(sel) != 1 || sel[0].id != c.id {
			t.Errorf("%s: the command that runs it alone, %q, runs %v, %v", c.id, alone, sel, err)
		}
	}
	for id, want := range map[string]string{
		"order-prefix-key": `10 objects under the check's prefix: "a.jpg", "a.jpg (1)"`,
		"order-random":     "500 objects under the check's prefix:",
		"versions-order":   `"b" PUT, DELETE; "d" PUT, DELETE, PUT; "m" PUT x6`,
		"conditional-put":  "One object, c, written with If-None-Match: *.",
		"key-charset":      `"c01\x01"`,
	} {
		var b strings.Builder
		explainCheck(&b, checkByID(t, id))
		if !strings.Contains(b.String(), want) {
			t.Errorf("%s: the explanation lacks %q:\n%s", id, want, b.String())
		}
	}
}

func checkByID(t *testing.T, id string) check {
	t.Helper()
	for _, c := range catalog(defaultSeed) {
		if c.id == id {
			return c
		}
	}
	t.Fatalf("no check %s", id)
	return check{}
}

// checksDocBlock is the docs' list of the checks: each one's id, group,
// basis with its AWS page, rule, and the impact of each severity it can
// find.
func checksDocBlock(checks []check) (string, error) {
	var b strings.Builder
	for _, c := range checks {
		about := []string{"group " + string(c.group)}
		switch c.basis {
		case documented:
			title, ok := docTitles[c.doc]
			if !ok {
				return "", fmt.Errorf("%s: no title for %s in docTitles", c.id, c.doc)
			}
			about = append(about, "documented in ["+title+"]("+c.doc+")")
		case established:
			about = append(about, "established: AWS S3 does this but does not document it")
		default:
			about = append(about, "capability: what AWS S3 accepts")
		}
		if c.versions {
			about = append(about, "needs `--versions-bucket`")
		}
		if c.costly {
			about = append(about, "runs with `--costly`")
		}
		words := len(strings.Fields(strings.Join(about, " ") + " " + c.rule))
		fmt.Fprintf(&b, "- **`%s`** (%s): %s.\n", c.id, strings.Join(about, "; "), mdText(c.rule))
		for _, sev := range []severity{silent, stop, minor, difference} {
			if s, ok := c.impact[sev]; ok {
				words += 1 + len(strings.Fields(s)) // severity and its impact
				fmt.Fprintf(&b, "  - %s: %s\n", kindOf(sev), mdText(s))
			}
		}
		if words > 120 {
			return "", fmt.Errorf("%s: %d description words including impacts, limit 120", c.id, words)
		}
	}
	return b.String(), nil
}

// TestDocsChecksBlock: the list of checks in the page for implementers,
// between its checks markers, is the catalog's. Run with UPDATE=1 to
// write it.
func TestDocsChecksBlock(t *testing.T) {
	const begin, end = "<!-- checks:begin -->\n", "<!-- checks:end -->"
	path := docs.Path(t, "reference/s3check.md")
	page, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	head, rest, ok := strings.Cut(string(page), begin)
	old, tail, ok2 := strings.Cut(rest, end)
	if !ok || !ok2 {
		t.Fatalf("%s has no %q and %q markers", path, strings.TrimSpace(begin), end)
	}
	block, err := checksDocBlock(catalog(defaultSeed))
	if err != nil {
		t.Fatal(err)
	}
	if os.Getenv("UPDATE") != "" {
		if err := os.WriteFile(path, []byte(head+begin+block+end+tail), 0o644); err != nil {
			t.Fatal(err)
		}
		return
	}
	if old != block {
		t.Errorf("%s: the block of checks is not the catalog's: run UPDATE=1 go test ./cmd/swath-s3check -run TestDocsChecksBlock\nwant:\n%s", path, block)
	}
}
