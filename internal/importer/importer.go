// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package importer holds what swath import needs whatever the kind of
// SOURCE it converts into a Swath dataset: the Kind every kind of SOURCE
// is described by, the flags all kinds share (Common), publication, the
// duckdb command line runner the range path sorts with, the stream path's
// overlap rules, the splitters a prior dataset's cuts give, and the errors
// and report fields every kind shares.
//
// Each kind is a package below, named as its command word without the
// hyphen (internal/importer/s3inventory: swath import s3-inventory), that
// exports its Kind. Adding a kind is one new package and one entry in
// the list of kinds in internal/command/import.go; nothing registers
// itself.
package importer

import (
	"errors"
	"fmt"
	"unicode/utf8"

	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/source"
)

// ErrMalformed marks an inventory value that cannot be imported: a key
// that is empty, not UTF-8, too long or badly encoded, a value that does
// not parse, a required flag that is null, or an entry of another bucket.
var ErrMalformed = errors.New("malformed inventory entry")

// ErrDuplicateVersion is a key listed twice with one version ID (null
// included): the inventory repeats an entry.
var ErrDuplicateVersion = errors.New("an entry is listed twice")

// MaxKeyBytes is the longest object key a dataset holds: the schemas' key
// cap, and S3's.
const MaxKeyBytes = 1024

// CheckKey refuses a key a dataset cannot hold: empty (KEY-2), not UTF-8
// (KEY-6), or over MaxKeyBytes.
func CheckKey(k string) error {
	switch {
	case len(k) == 0:
		return fmt.Errorf("%w: empty key", ErrMalformed)
	case len(k) > MaxKeyBytes:
		return fmt.Errorf("%w: key of %d bytes (S3's limit is %d): %.64q", ErrMalformed, len(k), MaxKeyBytes, k)
	case !utf8.ValidString(k):
		return fmt.Errorf("%w: key is not UTF-8: %.64q", ErrMalformed, k)
	}
	return nil
}

// OrderError is a row out of order: its key sorts before the previous
// row's, or (current objects) repeats it.
type OrderError struct {
	Prev, Key string
	Repeat    bool
}

func (e *OrderError) Error() string {
	if e.Repeat {
		return fmt.Sprintf("key %.64q repeats", e.Key)
	}
	return fmt.Sprintf("key %.64q sorts before the previous key %.64q", e.Key, e.Prev)
}

// FallbackError ends the stream path: the files are not sorted and
// disjoint enough to repair locally. With --mode auto the import sorts by
// range instead; --mode stream fails with it.
type FallbackError struct{ Reason string }

func (e *FallbackError) Error() string { return "stream mode: " + e.Reason }

// MaxClusterRuns is the most runs the stream path merges into one.
const MaxClusterRuns = 8

// Widespread reports whether n of total files or runs overlapping is past
// local repair: more than MaxClusterRuns, and more than a tenth.
func Widespread(n, total int) bool { return n > MaxClusterRuns && n*10 > total }

// Overlapping are the groups of runs (sorted by first key; span gives a
// run's first and last keys) whose key ranges overlap or touch, by their
// indexes: a run that starts at or before the furthest last key of the
// runs before it joins their group. A group of one is not returned.
// Touching runs share a key, which no two parts may.
func Overlapping[R any](runs []R, span func(R) (lo, hi string)) [][]int {
	var out [][]int
	var cur []int
	var hi string
	for i, r := range runs {
		lo, rhi := span(r)
		if i > 0 && lo <= hi {
			if len(cur) == 0 {
				cur = []int{i - 1}
			}
			cur = append(cur, i)
			hi = max(hi, rhi)
			continue
		}
		if len(cur) > 1 {
			out = append(out, cur)
		}
		cur, hi = nil, rhi
	}
	if len(cur) > 1 {
		out = append(out, cur)
	}
	return out
}

// SeedSplitters are n-1 splitters of about equal rows from a prior
// dataset's counted cuts: the first cut at or past each n-th of its rows.
// Cuts of no rows give none.
func SeedSplitters(cuts []source.Cut, n int) []string {
	var total int64
	for _, c := range cuts {
		total += c.Rows
	}
	if n <= 1 || total == 0 {
		return nil
	}
	var out []string
	var cum int64
	j := 1
	for _, c := range cuts {
		cum += c.Rows
		for j < n && cum*int64(n) >= total*int64(j) {
			if len(out) == 0 || c.Key > out[len(out)-1] {
				out = append(out, c.Key)
			}
			j++
		}
	}
	// The last cut is the prior dataset's last key: a splitter there
	// would leave the last range only the keys past it.
	if len(out) > 0 && len(cuts) > 0 && out[len(out)-1] == cuts[len(cuts)-1].Key {
		out = out[:len(out)-1]
	}
	return out
}

// DuckDBInfo is the duckdb command line an import ran.
type DuckDBInfo struct {
	Path    string `json:"path"`
	Version string `json:"version"`
}

// Timings are an import's phases, in milliseconds.
type Timings struct {
	StartedAt jsontime.Time `json:"started_at"`
	StageMs   int64         `json:"stage_ms"`
	ConvertMs int64         `json:"convert_ms"`
	PublishMs int64         `json:"publish_ms"`
	WallMs    int64         `json:"wall_ms"`
}
