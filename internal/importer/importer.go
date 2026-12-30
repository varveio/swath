// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package importer holds what swath import needs whatever the kind of
// SOURCE it converts into a Swath dataset: the Kind every kind of SOURCE
// is described by, the flags all kinds share (Common), staging, publication,
// the duckdb command line runner, the splitters a prior dataset's cuts give,
// and the errors and report fields every kind shares. Package sorted puts a
// kind's rows in key order.
//
// Each kind is a package below, named as its command word without the
// hyphen (internal/importer/s3inventory: swath import s3-inventory), that
// exports its Kind. Adding a kind is one new package and one entry in
// the list of kinds in internal/command/import.go; nothing registers
// itself.
package importer

import (
	"context"
	"errors"
	"fmt"
	"time"
	"unicode/utf8"

	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/registry"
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
		return fmt.Errorf("%w: key of %d bytes (the limit is %d): %.64q", ErrMalformed, len(k), MaxKeyBytes, k)
	case !utf8.ValidString(k):
		return fmt.Errorf("%w: key is not UTF-8: %.64q", ErrMalformed, k)
	}
	return nil
}

// StatesTime reports whether t can be a dataset's source_time: from 1970,
// before which no store wrote anything, to 9999, the last year with an RFC
// 3339 form, or the dataset would not reopen.
func StatesTime(t time.Time) bool { return t.Unix() >= 0 && t.UTC().Year() <= 9999 }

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

// FallbackError ends the stream path: more of the files overlap, or are not
// sorted, than it repairs. With --mode auto the import sorts by
// range instead; --mode stream fails with it.
type FallbackError struct{ Reason string }

func (e *FallbackError) Error() string { return "stream mode: " + e.Reason }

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
	Path    string `json:"path"`    // the command found
	Version string `json:"version"` // as --version prints it: v1.5.2
}

// Convert sets the time since start as converting, but for what from took to
// copy files before.
func (t *Timings) Convert(start time.Time, from *Fetcher) {
	if from != nil {
		t.StageMs = from.StageMs
	}
	t.ConvertMs = time.Since(start).Milliseconds() - t.StageMs
}

// Result is how every kind's report ends: the dataset made, and the time it
// took.
type Result struct {
	Output string `json:"output"` // redacted (registry.RedactPlace)
	Published
	Timings Timings `json:"timings"`

	start time.Time
}

// Start begins the account of an import into d; end is for its return.
func (r *Result) Start(d Destination) (end func()) {
	r.start = time.Now()
	r.Output, r.Timings.StartedAt = registry.RedactPlace(d.Out), jsontime.Of(r.start)
	return func() { r.Timings.WallMs = time.Since(r.start).Milliseconds() }
}

// Staged ends staging, which began with the import.
func (r *Result) Staged() { r.Timings.StageMs = time.Since(r.start).Milliseconds() }

// Publish is the package's, accounted for also when it fails.
func (r *Result) Publish(ctx context.Context, d Destination, schemaID string, produce Produce) (err error) {
	r.Published, err = Publish(ctx, d, schemaID, produce)
	r.Timings.PublishMs = r.PublishMs
	return err
}

// Summary is the closing block's account of a dataset made, with no note: a
// kind that has one to add has a Summary of its own.
func (r *Result) Summary() Summary {
	return Summary{Rows: r.Rows, Parts: r.Parts, ParquetBytes: r.ParquetBytes, WallMs: r.Timings.WallMs, Meta: r.meta}
}

// Timings are an import's phases, in milliseconds.
type Timings struct {
	StartedAt jsontime.Time `json:"started_at"`
	StageMs   int64         `json:"stage_ms"`
	ConvertMs int64         `json:"convert_ms"`
	PublishMs int64         `json:"publish_ms"`
	WallMs    int64         `json:"wall_ms"`
}
