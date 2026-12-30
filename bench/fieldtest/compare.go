// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"fmt"
	"strings"
)

// maxDifferences bounds what a comparison describes; it counts them all.
const maxDifferences = 20

// differences is what separates a listing from the rows it should hold.
type differences struct {
	Count  int      `json:"count"`
	Sample []string `json:"sample,omitempty"` // the first of them
}

func (d *differences) add(format string, args ...any) {
	if d.Count++; len(d.Sample) < maxDifferences {
		d.Sample = append(d.Sample, fmt.Sprintf(format, args...))
	}
}

// compare holds got, in the order it was stored, to want, which is in
// unsigned byte order. It never sorts got: a row out of place is a
// difference of its own, and is still compared with the row of its key.
// Times are compared to the microsecond; a zero time in want is not.
func compare(want, got []row) differences {
	var d differences
	index := make(map[string]int, len(want))
	for i, w := range want {
		index[w.key] = i
	}
	seen := make([]bool, len(want))
	for i, g := range got {
		if i > 0 && strings.Compare(got[i-1].key, g.key) > 0 {
			d.add("row %d: %q is out of order: it follows %q", i+1, g.key, got[i-1].key)
		}
		j, ok := index[g.key]
		if !ok {
			d.add("row %d: %q is extra", i+1, g.key)
			continue
		}
		if seen[j] {
			d.add("row %d: %q is repeated", i+1, g.key)
			continue
		}
		seen[j] = true
		w := want[j]
		if g.size != w.size {
			d.add("%q has size %d, want %d", g.key, g.size, w.size)
		}
		if g.etag != w.etag {
			d.add("%q has ETag %q, want %q", g.key, g.etag, w.etag)
		}
		if g.class != w.class {
			d.add("%q has storage class %q, want %q", g.key, g.class, w.class)
		}
		if !w.modified.IsZero() && !micros(g.modified).Equal(micros(w.modified)) {
			d.add("%q was modified %s, want %s", g.key, micros(g.modified), micros(w.modified))
		}
	}
	for j, w := range want {
		if !seen[j] {
			d.add("%q is missing", w.key)
		}
	}
	return d
}
