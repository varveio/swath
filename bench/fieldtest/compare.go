// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package main

import (
	"crypto/md5"
	"encoding/hex"
	"errors"
	"fmt"
	"strings"
	"time"
)

// row is one object as a listing shows it.
type row struct {
	key      string
	size     int64
	md5      string // of the content, in hex; noMD5 for one listed without; notCompared
	modified time.Time
}

// notCompared is the md5 of an expected row that does not tell its content's.
const notCompared = ""

// expected is what a listing of the objects must show; only their times are
// not known from the corpus.
func expected(objects []object) []row {
	out := make([]row, len(objects))
	for i, o := range objects {
		sum := md5.Sum(o.body())
		out[i] = row{key: o.key, size: o.size, md5: hex.EncodeToString(sum[:])}
	}
	return out
}

// window is the time in which the objects were written, both ends included.
type window struct{ from, to time.Time }

// clockSkew is how far the store's clock may be from the one here.
const clockSkew = time.Minute

// parseWindow reads FROM/TO, as String writes it. "" is any time up to now,
// but none at the epoch, where a time that was never set would be.
func parseWindow(s string) (window, error) {
	if s == "" {
		return window{time.Unix(1, 0), time.Now().Add(clockSkew)}, nil
	}
	from, to, _ := strings.Cut(s, "/")
	var w window
	var err1, err2 error
	w.from, err1 = time.Parse(time.RFC3339, from)
	w.to, err2 = time.Parse(time.RFC3339, to)
	if err1 != nil || err2 != nil || w.to.Before(w.from) {
		return window{}, errors.New("-filled is not FROM/TO, two RFC 3339 times in order")
	}
	return w, nil
}

func (w window) String() string {
	return w.from.UTC().Format(time.RFC3339) + "/" + w.to.UTC().Format(time.RFC3339)
}

// holds reports whether t is in w.
func (w window) holds(t time.Time) bool { return !t.Before(w.from) && !t.After(w.to) }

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
// unsigned byte order, and its times to when. It never sorts got: a row out
// of place is a difference of its own, and is still compared with the row of
// its key.
func compare(want, got []row, when window) differences {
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
		if w.md5 != notCompared && g.md5 != w.md5 {
			d.add("%q has MD5 %q, want %q", g.key, g.md5, w.md5)
		}
		if !when.holds(g.modified) {
			d.add("%q was modified %s, not within %s", g.key, g.modified.Format(time.RFC3339Nano), when)
		}
	}
	for j, w := range want {
		if !seen[j] {
			d.add("%q is missing", w.key)
		}
	}
	return d
}
