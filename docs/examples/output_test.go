// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package examples

import (
	"fmt"
	"regexp"
	"sort"
	"strings"
	"testing"
)

// Bind only a displayed value of a known type. Nothing can span a row,
// consume an arbitrary cell, or make a line or warning optional.
type binding struct {
	Name, Type, Shown string
}

const dateTime = `[0-9]{4}-[0-9]{2}-[0-9]{2} [0-9]{2}:[0-9]{2}:[0-9]{2}`

var valueTypes = map[string]string{
	"size":            `[0-9]+(?:\.[0-9]+)? (?:[KMGT]i)?B`,
	"local-timestamp": dateTime,
	"interval":        dateTime + `(?: to [0-9]{2}:[0-9]{2}:[0-9]{2}| UTC to ` + dateTime + `) UTC`,
	"seconds-ago":     `[0-9]+ seconds ago`,
	"timestamp":       `[0-9]{4}-[0-9]{2}-[0-9]{2}T[0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?Z`,
	"inventory-id":    `inv_[a-z0-9]{20}`,
	// A closing line's elapsed time is followed by the run's rate once the
	// run takes rateMin or more (statsLines in internal/command), as on a
	// slow runner.
	"elapsed": `[0-9]+(?:\.[0-9]+)?s(?: · [0-9]{1,3}(?:,[0-9]{3})* (?:keys|rows|entries)/s)?`,
	"digest":  `[0-9a-f]{64}`,
}

func matchOutput(want, got string, bindings []binding, values map[string]string) error {
	sort.SliceStable(bindings, func(i, j int) bool { return len(bindings[i].Shown) > len(bindings[j].Shown) })
	var pattern strings.Builder
	var names []string
	pattern.WriteString("^")
	for len(want) > 0 {
		pos := -1
		var next binding
		for _, b := range bindings {
			at := strings.Index(want, b.Shown)
			if at >= 0 && (pos < 0 || at < pos) {
				pos, next = at, b
			}
		}
		if pos < 0 {
			pattern.WriteString(regexp.QuoteMeta(want))
			break
		}
		pattern.WriteString(regexp.QuoteMeta(want[:pos]))
		pattern.WriteString("(" + valueTypes[next.Type] + ")")
		names = append(names, next.Name)
		want = want[pos+len(next.Shown):]
	}
	pattern.WriteString("$")
	match := regexp.MustCompile(pattern.String()).FindStringSubmatch(got)
	if match == nil {
		return fmt.Errorf("different bytes")
	}
	for i, name := range names {
		actual := match[i+1]
		if old, ok := values[name]; ok && old != actual {
			return fmt.Errorf("%s changed from %q to %q", name, old, actual)
		}
		values[name] = actual
	}
	return nil
}

func TestOutputBindings(t *testing.T) {
	b := []binding{{"listing", "inventory-id", "inv_aaaaaaaaaaaaaaaaaaaa"}}
	values := map[string]string{}
	const received = "inv_bbbbbbbbbbbbbbbbbbbb"
	if err := matchOutput(b[0].Shown, received, b, values); err != nil {
		t.Fatal(err)
	}
	for _, bad := range []string{received + "\nwarning: incomplete", b[0].Shown, "", "…"} {
		if matchOutput(b[0].Shown, bad, b, values) == nil {
			t.Errorf("accepted changed ID or result %q", bad)
		}
	}
}

// A run that takes rateMin or more adds its rate to the closing line, so an
// example's elapsed time also matches a slow runner's time and rate.
func TestElapsedRate(t *testing.T) {
	const want = "  complete: 2 objects, 6 B in 0.0s → inventory (1 part, 3.67 KiB)\n"
	b := []binding{{"listing", "elapsed", "0.0s"}, {"part", "size", "3.67 KiB"}}
	for _, got := range []string{
		"  complete: 2 objects, 6 B in 6.6s · 0 keys/s → inventory (1 part, 2.24 KiB)\n",
		"  complete: 2 objects, 6 B in 12.0s · 1,234 rows/s → inventory (1 part, 2.24 KiB)\n",
		"  complete: 2 objects, 6 B in 3.1s · 1 entries/s → inventory (1 part, 2.24 KiB)\n",
	} {
		if err := matchOutput(want, got, b, map[string]string{}); err != nil {
			t.Errorf("rejected a slow run's closing line %q: %v", got, err)
		}
	}
	for _, bad := range []string{
		"  complete: 2 objects, 6 B in 6.6s · → inventory (1 part, 2.24 KiB)\n",
		"  complete: 2 objects, 6 B in 6.6s · 0 bytes/s → inventory (1 part, 2.24 KiB)\n",
		"  complete: 2 objects, 6 B in 6.6s · 0 keys/s · 0 keys/s → inventory (1 part, 2.24 KiB)\n",
		"  complete: 2 objects, 6 B in 6.6s · 12,34 keys/s → inventory (1 part, 2.24 KiB)\n",
	} {
		if matchOutput(want, bad, b, map[string]string{}) == nil {
			t.Errorf("accepted %q", bad)
		}
	}
}
