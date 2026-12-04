// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package docs_test

import (
	"crypto/sha256"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"testing"

	"github.com/varveio/swath/docs/internal/manual"
)

var limits = map[string]int{"I": 300, "T": 1200, "H": 1200, "C": 1000, "P": 900, "F": 1400, "R": 1200, "M": 1000, "S": 1200, "L": 1200}
var listMarker = regexp.MustCompile(`^(?:[-*+]|[0-9]+[.)])(?:\s+|$)`)
var step = regexp.MustCompile(`^([0-9]+)\. .+`)

type section struct {
	heading string
	words   int
}

// sections counts subheadings with their enclosing entry. Parked sections
// keep their old bookmarks but do not spend the destination's prose budget.
func sections(prose, page string, destinations map[string]bool, complete bool) ([]section, error) {
	result := []section{{}}
	parked := false
	for _, line := range strings.Split(prose, "\n") {
		line = strings.TrimSpace(line)
		if h, ok := strings.CutPrefix(line, "## "); ok {
			if dest, ok := strings.CutPrefix(h, "To move: "); ok {
				dest = strings.TrimPrefix(strings.Trim(dest, "`"), "docs/")
				if dest == page {
					return nil, fmt.Errorf("To move destination is the page itself")
				}
				if !destinations[dest] {
					return nil, fmt.Errorf("unknown To move destination %q", dest)
				}
				if complete {
					return nil, fmt.Errorf("To move section remains after all planned pages landed")
				}
				parked = true
			} else if parked {
				return nil, fmt.Errorf("section %q follows parked content; put To move sections at the foot", h)
			} else {
				result = append(result, section{heading: h})
			}
		}
		line = strings.TrimSpace(strings.TrimLeft(line, ">"))
		if parked || strings.HasPrefix(line, "#") || strings.HasPrefix(line, "|") {
			continue
		}
		result[len(result)-1].words += len(strings.Fields(listMarker.ReplaceAllString(line, "")))
	}
	return result, nil
}

func TestProseSections(t *testing.T) {
	for _, c := range []struct {
		body string
		want []section
	}{
		{"> - ```sh\n>   command here\n>   ```\nNext.", []section{{"", 1}}},
		{"One two three.\n\nFour five.", []section{{"", 5}}},
		{"# A title\n| a | b |\n|---|---|\n> One two.", []section{{"", 2}}},
		{"One.\n````md\n```\n## hidden\n```\n````\nTwo.", []section{{"", 2}}},
		{"~~~\ncode\n```\ncode\n~~~\nOne.", []section{{"", 1}}},
		{"- One two\n  ```sh\n  command here\n  ```\n* Three\n1. Four five", []section{{"", 5}}},
		{"Intro.\n<!--\n## hidden\n-->\n## First\n> - One\n### detail\nTwo\n## Second\nThree four", []section{{"", 1}, {"First", 2}, {"Second", 2}}},
		{"One.\n## To move: docs/query.md\nTwo\n### Old heading\nThree", []section{{"", 1}}},
	} {
		prose, _, err := manual.Markdown(c.body)
		if err != nil {
			t.Fatal(err)
		}
		got, err := sections(prose, "source.md", map[string]bool{"query.md": true}, false)
		if err != nil || !slices.Equal(got, c.want) {
			t.Errorf("%q: %v, %v; want %v", c.body, got, err, c.want)
		}
	}
}

func readAllowances(t *testing.T, filename string) map[string]int {
	t.Helper()
	b, err := os.ReadFile(filename)
	if err != nil {
		t.Fatal(err)
	}
	rows := map[string]int{}
	for _, line := range strings.Split(string(b), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		raw, key, ok := strings.Cut(line, "\t")
		n, err := strconv.Atoi(raw)
		if !ok || key == "" || err != nil || n <= 0 || rows[key] != 0 {
			t.Fatalf("%s: invalid or duplicate allowance %q", filename, line)
		}
		rows[key] = n
	}
	return rows
}

func checkLegacyRoutes(t *testing.T) {
	t.Helper()
	b, err := os.ReadFile("testdata/legacy-routes.tsv")
	if err != nil {
		t.Fatal(err)
	}
	var routes []string
	for _, line := range strings.Split(string(b), "\n") {
		if line == "" || strings.HasPrefix(line, "#") {
			continue
		}
		route, _, _ := strings.Cut(line, "\t")
		routes = append(routes, route)
		path, ok := strings.CutPrefix(route, "/docs/")
		if !ok || strings.Contains(path, "#") || route == "/docs/sources" || route == "/docs/commands/" || route == "/docs/reference/" {
			continue
		}
		targets := []string{filepath.Join(path, "README.md")}
		if path != "" && !strings.HasSuffix(path, "/") {
			targets = append(targets, path+".md")
		}
		if !slices.ContainsFunc(targets, func(name string) bool {
			info, err := os.Stat(name)
			return err == nil && info.Mode().IsRegular()
		}) {
			t.Errorf("legacy route %s needs one of %v", route, targets)
		}
	}
	slices.Sort(routes)
	// SHA-256 of sorted column one, one LF-terminated route per row.
	sum := fmt.Sprintf("%x", sha256.Sum256([]byte(strings.Join(routes, "\n")+"\n")))
	if len(routes) != 643 || sum != "dcc8ce6a72182e13b11515d583395fd931bf5d07241282290d06344d31b51403" {
		t.Errorf("legacy route baseline changed: %d rows, SHA-256 %s", len(routes), sum)
	}
}

// Budget and shape debts are individual, exact and removable. Lower the
// stored count on a reduction; delete the row when the public limit is met.
func TestPageLimits(t *testing.T) {
	checkLegacyRoutes(t)
	pages, err := manual.Pages(".")
	if err != nil {
		t.Fatal(err)
	}
	live := map[string]bool{}
	destinations := map[string]bool{}
	for _, p := range pages {
		live[p.Path] = p.Published
		destinations[p.Path] = true
	}
	// The site publishes docs recursively. Detect an unclassified page even
	// without Node installed; check-site also compares the actual built set.
	err = filepath.WalkDir(".", func(name string, d fs.DirEntry, err error) error {
		if err != nil {
			return err
		}
		if d.IsDir() && slices.Contains([]string{"ops", "internals", "testdata", "assets"}, d.Name()) {
			return fs.SkipDir
		}
		if !d.IsDir() && filepath.Ext(name) == ".md" && name != "style.md" && name != "sources.md" && !live[filepath.ToSlash(name)] {
			t.Errorf("unclassified manual page %s", name)
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	complete := manual.Complete(pages)
	baseline := readAllowances(t, "testdata/manual-allowances.baseline.tsv")
	pending := map[string]int{}
	const allowanceDir = "testdata/allowances"
	err = filepath.WalkDir(allowanceDir, func(file string, d fs.DirEntry, err error) error {
		if file == allowanceDir && os.IsNotExist(err) {
			return nil // last allowance retired
		}
		if err != nil || d.IsDir() {
			return err
		}
		owner := strings.TrimPrefix(filepath.ToSlash(file), allowanceDir+"/")
		owner = strings.TrimSuffix(owner, ".tsv") + ".md"
		if !live[owner] || filepath.Ext(file) != ".tsv" {
			return fmt.Errorf("orphaned page allowances %s", file)
		}
		for key, n := range readAllowances(t, file) {
			page, _, _ := strings.Cut(key, " / ")
			if owner != page {
				return fmt.Errorf("%s: misplaced allowance %s", file, key)
			}
			if n > baseline[key] {
				t.Errorf("%s: allowance %d exceeds frozen baseline %d", key, n, baseline[key])
			}
			pending[key] = n
		}
		return nil
	})
	if err != nil {
		t.Fatal(err)
	}
	if complete && len(pending) != 0 {
		t.Error("allowances remain after all planned pages landed")
	}
	check := func(key string, actual, limit int) {
		was, found := pending[key]
		delete(pending, key)
		switch {
		case found && actual <= limit:
			t.Errorf("%s: remove expired allowance %d (now %d, limit %d)", key, was, actual, limit)
		case found && actual != was:
			t.Errorf("%s: now %d, allowance %d; over-limit counts can only shrink and must match", key, actual, was)
		case !found && actual > limit:
			t.Errorf("%s: %d exceeds limit %d", key, actual, limit)
		}
	}
	for _, p := range pages {
		if !p.Published {
			continue
		}
		b, err := os.ReadFile(p.Path)
		if err != nil {
			t.Fatal(err)
		}
		prose, fences, err := manual.Markdown(string(b))
		if err != nil {
			t.Fatalf("%s: %v", p.Path, err)
		}
		ss, err := sections(prose, p.Path, destinations, complete)
		if err != nil {
			t.Fatalf("%s: %v", p.Path, err)
		}
		total := 0
		var heads []string
		steps := 0
		for i, s := range ss {
			total += s.words
			if i > 0 {
				heads = append(heads, s.heading)
			}
			if (p.Kind == "S" || p.Kind == "L") && i > 0 {
				if s.words == 0 {
					t.Errorf("%s: empty entry %q", p.Path, s.heading)
				}
				check(p.Path+" / "+s.heading, s.words, 150)
			}
			if p.Kind == "G" && (i == 0 || s.heading == "Description") {
				check(p.Path+" / "+s.heading, s.words, 120)
			}
			if (p.Kind == "T" || p.Kind == "H") && step.MatchString(s.heading) {
				steps++
				if !strings.HasPrefix(s.heading, strconv.Itoa(steps)+". ") {
					t.Errorf("%s: missing step %d before %q", p.Path, steps, s.heading)
				}
			}
		}
		if p.Kind != "G" {
			check(p.Path, total, limits[p.Kind])
		}
		var tableLines, codeLines int
		for _, line := range strings.Split(prose, "\n") {
			if strings.HasPrefix(strings.TrimSpace(line), "|") {
				tableLines++
			}
		}
		for _, fence := range fences {
			codeLines += strings.Count(fence.Body, "\n")
		}
		t.Logf("%s (%s): %d prose words, %d table lines, %d fenced lines", p.Path, p.Kind, total, tableLines, codeLines)
		var required []string
		switch p.Kind {
		case "H", "T":
			if steps == 0 {
				check(p.Path+" / missing numbered steps", 1, 0)
			}
			if p.Kind == "T" && steps > 8 {
				t.Errorf("%s: %d steps, limit 8", p.Path, steps)
			}
			required = []string{"Check it worked", "Next"}
		case "C":
			required = []string{"How it works", "Example", "What it does not do", "Related"}
		case "G":
			if strings.HasPrefix(p.Path, "commands/") {
				required = []string{"Synopsis", "Description", "Examples", "See also"}
			}
		case "S", "L":
			if len(heads) == 0 {
				t.Errorf("%s: no linkable entries", p.Path)
			}
		}
		last := -1
		for _, h := range required {
			at := slices.Index(heads, h)
			if at < 0 {
				check(p.Path+" / missing "+h, 1, 0)
				continue
			}
			if at <= last {
				t.Errorf("%s: %s out of order", p.Path, h)
			}
			last = at
		}
	}
	for key := range pending {
		t.Errorf("%s: stale allowance", key)
	}
}
