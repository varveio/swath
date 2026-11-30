// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"context"
	"fmt"
	"io"
	"slices"
	"strings"
)

// explainCheck prints what c checks: its rule, why S3 is held to it and
// the AWS page that says so, what it plants and what it asks, and what a
// client that follows S3's rules experiences on a store that does
// otherwise.
func explainCheck(w io.Writer, c check) {
	fmt.Fprintf(w, "%s (group %s)\n\n", c.id, c.group)
	fmt.Fprintf(w, "Rule: %s.\n", c.rule)
	fmt.Fprintf(w, "Basis: %s.\n", basisText[c.basis])
	if c.doc != "" {
		fmt.Fprintf(w, "AWS page: %s\n", c.doc)
	}
	for _, note := range []struct {
		on   bool
		text string
	}{
		{c.versions, "It needs --versions-bucket: a second scratch bucket, with versioning on."},
		{c.costly, "It is costly (hundreds of PUTs): it runs with --costly, or when --only names it."},
		{c.writes, "It writes more than its fixture, so fixture judge, which writes nothing, skips it."},
	} {
		if note.on {
			fmt.Fprintln(w, note.text)
		}
	}
	fmt.Fprintf(w, "\nPlants: %s\nAsks: %s\n\nWhat a client that follows S3's rules experiences where the store does otherwise:\n", plantsOf(c), c.asks)
	for _, sev := range []severity{silent, stop, minor, difference} {
		if s, ok := c.impact[sev]; ok {
			fmt.Fprintf(w, "  %s: %s\n", kindOf(sev), s)
		}
	}
	fmt.Fprintln(w, "A finding can also break a rule every listing keeps (a key missing, a request left unanswered); it then names that rule and its impact.")
	needs := ""
	if c.versions {
		needs = " --versions-bucket V"
	}
	fmt.Fprintf(w, "\nRun it alone: %s run --endpoint URL --bucket B%s --only %s\n", name, needs, c.id)
}

// plantsOf is what c writes before it asks anything: its fixture, named by
// running it in a phase that plants nothing, or the history the versions
// checks write, or what the catalog says.
func plantsOf(c check) string {
	switch {
	case c.plants != "":
		return c.plants
	case c.versions:
		return historyText()
	}
	var keys []string
	t := &checkRun{ctx: context.Background(), chk: &c, res: &result{}, phase: fixtureOnly, collect: func(ks ...string) { keys = append(keys, ks...) }}
	_ = c.run(t) // errPlanted, once the fixture is named
	slices.Sort(keys)
	const shown = 12
	quoted := make([]string, 0, shown)
	for _, k := range keys[:min(len(keys), shown)] {
		quoted = append(quoted, quoteKey(k))
	}
	s := fmt.Sprintf("%d objects under the check's prefix: %s", len(keys), strings.Join(quoted, ", "))
	if len(keys) > shown {
		s += fmt.Sprintf(" and %d more", len(keys)-shown)
	}
	return s + "."
}

// historyText is the history the versions checks write, each key's writes
// in the order made.
func historyText() string {
	var names []string
	ops := map[string][]string{}
	for _, h := range history {
		if _, ok := ops[h.name]; !ok {
			names = append(names, h.name)
		}
		op := "PUT"
		if h.del {
			op = "DELETE"
		}
		ops[h.name] = append(ops[h.name], op)
	}
	parts := make([]string, len(names))
	for i, n := range names {
		var runs []string
		for o := ops[n]; len(o) > 0; {
			k := 1
			for k < len(o) && o[k] == o[0] {
				k++
			}
			if k > 1 {
				runs = append(runs, fmt.Sprintf("%s x%d", o[0], k))
			} else {
				runs = append(runs, o[0])
			}
			o = o[k:]
		}
		parts[i] = quoteKey(n) + " " + strings.Join(runs, ", ")
	}
	return "on the versioned bucket, under the check's prefix, in this order (a DELETE makes a delete marker): " + strings.Join(parts, "; ") + "."
}
