// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package units

import (
	"bufio"
	"encoding/json"
	"errors"
	"os"
	"strconv"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/reader/du/tree"
)

// sharedCase is a line of testdata/units.jsonl (the package comment).
type sharedCase struct {
	Kind     string     `json:"kind"`
	Input    string     `json:"input"`
	Now      time.Time  `json:"now"`
	Accepted bool       `json:"accepted"`
	Value    string     `json:"value"`
	Fraction bool       `json:"fraction"`
	End      *time.Time `json:"end"`
	Error    string     `json:"error"`
}

// TestSharedCases holds the parser to the grammar's shared cases.
func TestSharedCases(t *testing.T) {
	f, err := os.Open("testdata/units.jsonl")
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	seen := map[string]int{}
	lines := bufio.NewScanner(f)
	for lines.Scan() {
		var c sharedCase
		d := json.NewDecoder(strings.NewReader(lines.Text()))
		d.DisallowUnknownFields()
		if err := d.Decode(&c); err != nil {
			t.Fatalf("%s: %v", lines.Text(), err)
		}
		seen[c.Kind+strconv.FormatBool(c.Accepted)]++
		var value string
		var fraction bool
		var end time.Time
		switch c.Kind {
		case "size":
			var n int64
			n, fraction, err = ParseSize(c.Input)
			value = strconv.FormatInt(n, 10)
		case "duration":
			var d time.Duration
			d, err = ParseDuration(c.Input)
			value = strconv.FormatFloat(d.Seconds(), 'f', -1, 64)
		case "time":
			var at Time
			at, err = ParseTime(c.Input, c.Now)
			value, end = at.Start.Format(time.RFC3339Nano), at.End
		default:
			t.Fatalf("unknown kind: %s", lines.Text())
		}
		if !c.Accepted {
			class := map[string]error{"form": ErrForm, "range": ErrRange}[c.Error]
			if class == nil || !errors.Is(err, class) {
				t.Errorf("%s: got %q, %v", lines.Text(), value, err)
			}
			continue
		}
		if c.End == nil {
			c.End = &time.Time{}
		}
		if err != nil || value != c.Value || fraction != c.Fraction || !end.Equal(*c.End) {
			t.Errorf("%s: got %q, fraction %v, end %v, %v", lines.Text(), value, fraction, end, err)
		}
	}
	if err := lines.Err(); err != nil {
		t.Fatal(err)
	}
	for _, k := range []string{"size", "duration", "time"} {
		if seen[k+"true"] == 0 || seen[k+"false"] == 0 {
			t.Errorf("%s: %d cases accepted, %d refused", k, seen[k+"true"], seen[k+"false"])
		}
	}
}

// TestSizesPrintedAreRead: a size Swath prints for people is a SIZE of the
// value it shows, in the same powers of 1024.
func TestSizesPrintedAreRead(t *testing.T) {
	for shift := range 62 {
		n := int64(1) << shift
		shown := tree.Size(n)
		got, _, err := ParseSize(shown)
		if err != nil || got < n-n/100 || got > n+n/100 {
			t.Errorf("%d prints as %q, which reads as %d, %v", n, shown, got, err)
		}
	}
}

// TestOwnForms: what Swath reads beyond the shared cases, as it did before
// there were any.
func TestOwnForms(t *testing.T) {
	for in, want := range map[string]int64{".5K": 512, "1.K": 1024, " 64 MB ": 64e6} {
		if got, _, err := ParseSize(in); err != nil || got != want {
			t.Errorf("size %q: %d, %v", in, got, err)
		}
	}
	for in, want := range map[string]time.Duration{"0": 0, "500ms": 500 * time.Millisecond, "1m0.5s": 60500 * time.Millisecond, "100us": 100 * time.Microsecond,
		"100µs": 100 * time.Microsecond, "7ns": 7, "100ms1d": 24*time.Hour + 100*time.Millisecond} {
		if got, err := ParseDuration(in); err != nil || got != want {
			t.Errorf("duration %q: %v, %v", in, got, err)
		}
	}
	now := time.Date(2026, 12, 30, 12, 0, 0, 0, time.UTC)
	for in, want := range map[string]string{"7d": "2026-12-23T12:00:00Z", "1.5h": "2026-12-30T10:30:00Z", "2026-12-01 12:00:00Z": "2026-12-01T12:00:00Z", " 2026-12-01 ": "2026-12-01T00:00:00Z"} {
		if got, err := ParseTime(in, now); err != nil || got.Start.Format(time.RFC3339) != want {
			t.Errorf("time %q: %v, %v", in, got.Start, err)
		}
	}
	if _, err := ParseTime("0", now); !errors.Is(err, ErrForm) {
		t.Errorf("0 is no time: %v", err)
	}
}

// TestTimeOfDayNeedsZone: the refusal shows the time to type instead.
func TestTimeOfDayNeedsZone(t *testing.T) {
	for _, in := range []string{"2026-12-01T12:00", "2026-12-01 12:00:00"} {
		_, err := ParseTime(in, time.Time{})
		if err == nil || err.Error() != "a time of day needs its zone: 2026-12-01T12:00:00Z for UTC, or an offset, as 2026-12-01T12:00:00+02:00" {
			t.Errorf("%q: %v", in, err)
		}
	}
}

// TestLast: a date covers its day to the last microsecond, an instant itself.
func TestLast(t *testing.T) {
	for in, want := range map[string]string{"2026-01-31": "2026-01-31T23:59:59.999999Z", "2026-01-31T12:00:00Z": "2026-01-31T12:00:00Z"} {
		at, err := ParseTime(in, time.Time{})
		if err != nil || at.Last().Format(time.RFC3339Nano) != want {
			t.Errorf("%q: %v, %v", in, at.Last(), err)
		}
	}
}
