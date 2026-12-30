// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package units

import (
	"bytes"
	"crypto/sha256"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"math/big"
	"os"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/reader/du/tree"
)

// sharedSum is the SHA-256 of testdata/quantities.golden.json, a copy of
// Varve's api/v1/spec/quantities.golden.json. The grammar is Varve's to
// change: copy the file again, whole, and never edit it here.
const sharedSum = "064eaf4bd67e0068767a99bf014122c4cb2dc427882bc196808dffed8606c338"

// cases is a table of cases: Varve's, or Swath's own (testdata/swath.json).
type cases struct {
	Now   time.Time `json:"now"`
	Sizes []struct {
		Text     string `json:"text"`
		Bytes    int64  `json:"bytes,string"`
		Fraction bool   `json:"fraction"`
		Refused  bool   `json:"refused"`
	} `json:"sizes"`
	Durations   []durationCase `json:"durations"`
	Times       []timeCase     `json:"times"`
	Comparisons []struct {
		Size string `json:"size"`
		Time string `json:"time"`
		GTE  string `json:"gte"`
		LT   string `json:"lt"`
		None bool   `json:"none"`
	} `json:"comparisons"`
	Timeouts []durationCase `json:"timeouts"` // Swath's: ParseTimeout
	Bounds   []timeCase     `json:"bounds"`   // Swath's: ParseBound
}

type durationCase struct {
	Text        string      `json:"text"`
	Seconds     json.Number `json:"seconds"`
	Nanoseconds int64       `json:"nanoseconds,string"`
	Refused     bool        `json:"refused"`
}

type timeCase struct {
	Text     string    `json:"text"`
	At       time.Time `json:"at"`
	From     time.Time `json:"from"`
	To       time.Time `json:"to"`
	Relative bool      `json:"relative"`
	Refused  bool      `json:"refused"`
}

func readCases(t *testing.T, name string) (cases, []byte) {
	t.Helper()
	text, err := os.ReadFile(name)
	if err != nil {
		t.Fatal(err)
	}
	var c cases
	d := json.NewDecoder(bytes.NewReader(text))
	d.DisallowUnknownFields()
	if err := d.Decode(&c); err != nil {
		t.Fatalf("%s: %v", name, err)
	}
	return c, text
}

// refused checks a refusal: the case wants one, and it is of a class.
func refused(t *testing.T, kind, text string, want bool, err error) bool {
	t.Helper()
	if want != (err != nil) || err != nil && !errors.Is(err, ErrForm) && !errors.Is(err, ErrRange) {
		t.Errorf("%s %q: refused %v, %v", kind, text, want, err)
	}
	return want || err != nil
}

func checkDurations(t *testing.T, kind string, cases []durationCase, parse func(string) (time.Duration, error)) {
	t.Helper()
	for _, c := range cases {
		got, err := parse(c.Text)
		if refused(t, kind, c.Text, c.Refused, err) {
			continue
		}
		want := c.Nanoseconds
		if c.Seconds != "" {
			n, ok := new(big.Rat).SetString(c.Seconds.String())
			if n.Mul(n, big.NewRat(1e9, 1)); !ok || !n.IsInt() {
				t.Fatalf("%s %q: seconds %s", kind, c.Text, c.Seconds)
			}
			want = n.Num().Int64()
		}
		if int64(got) != want {
			t.Errorf("%s %q: %d ns, want %d", kind, c.Text, got, want)
		}
	}
}

func checkTimes(t *testing.T, kind string, now time.Time, cases []timeCase, parse func(string, time.Time) (Time, error)) {
	t.Helper()
	for _, c := range cases {
		got, err := parse(c.Text, now)
		if refused(t, kind, c.Text, c.Refused, err) {
			continue
		}
		if !c.At.IsZero() {
			c.From, c.To = c.At, c.At.Add(time.Nanosecond)
		}
		open := got.End.Year() > 9999
		if !got.Start.Equal(c.From) || open != c.To.IsZero() || !open && !got.End.Equal(c.To) || got.Relative != c.Relative || got.Instant() != !c.At.IsZero() {
			t.Errorf("%s %q: %+v, want %+v", kind, c.Text, got, c)
		}
	}
}

// TestSharedCases holds the parser to every case of the shared table, which is
// Varve's own, byte for byte.
func TestSharedCases(t *testing.T) {
	c, text := readCases(t, "testdata/quantities.golden.json")
	if sum := fmt.Sprintf("%x", sha256.Sum256(text)); sum != sharedSum {
		t.Errorf("the shared table is not the copy recorded: SHA-256 %s, want %s", sum, sharedSum)
	}
	for _, s := range c.Sizes {
		n, fraction, err := ParseSize(s.Text)
		if !refused(t, "size", s.Text, s.Refused, err) && (n != s.Bytes || fraction != s.Fraction) {
			t.Errorf("size %q: %d, fraction %v, want %d, %v", s.Text, n, fraction, s.Bytes, s.Fraction)
		}
	}
	for i := range c.Times { // the table's next version refuses the year 0
		c.Times[i].Refused = c.Times[i].Refused || strings.HasPrefix(c.Times[i].Text, "0000-")
	}
	checkDurations(t, "duration", c.Durations, ParseDuration)
	checkTimes(t, "time", c.Now, c.Times, ParseTime)
	// Every form a flag, a timeout or a bound reads besides is Swath's: these
	// take whatever the shared table accepts, with the same value.
	for _, d := range c.Durations {
		if d.Refused {
			continue
		}
		checkDurations(t, "timeout", []durationCase{d}, ParseTimeout)
	}
	for _, at := range c.Times {
		if !at.Refused {
			checkTimes(t, "bound", c.Now, []timeCase{at}, ParseBound)
		}
	}
}

// TestSwathCases: what Swath reads beside the shared grammar, and what it
// does not.
func TestSwathCases(t *testing.T) {
	c, _ := readCases(t, "testdata/swath.json")
	if len(c.Timeouts) == 0 || len(c.Bounds) == 0 {
		t.Fatal("no cases")
	}
	checkDurations(t, "timeout", c.Timeouts, ParseTimeout)
	checkTimes(t, "bound", c.Now, c.Bounds, ParseBound)
	for _, d := range c.Timeouts {
		if _, err := ParseDuration(d.Text); err == nil {
			t.Errorf("duration %q accepted: a case of the shared table, not Swath's", d.Text)
		}
	}
	for _, b := range c.Bounds {
		if _, err := ParseTime(b.Text, c.Now); err == nil {
			t.Errorf("time %q accepted: a case of the shared table, not Swath's", b.Text)
		}
	}
}

// TestSharedComparisons: the spans ParseSize and ParseTime answer give every
// bound of the shared table. (Swath's own flags take at least, at most and
// both: internal/filter.)
func TestSharedComparisons(t *testing.T) {
	c, _ := readCases(t, "testdata/quantities.golden.json")
	for _, row := range c.Comparisons {
		text, value := row.Size+row.Time, func(text string) (first, end *big.Int) {
			t.Helper()
			if row.Size != "" {
				n, fraction, err := ParseSize(text)
				if err != nil {
					t.Fatalf("%q: %v", text, err)
				}
				first = big.NewInt(n)
				end = new(big.Int).Add(first, big.NewInt(1))
				if fraction {
					first = end // of no whole byte
				}
				return first, end
			}
			at, err := ParseTime(text, c.Now)
			if err != nil {
				t.Fatalf("%q: %v", text, err)
			}
			return nanos(at.Start), nanos(at.End)
		}
		op := text[:len(text)-len(strings.TrimLeft(text, "<>="))]
		low, high, between := strings.Cut(text[len(op):], "..")
		if !between {
			high = low
		}
		lowFirst, lowEnd := value(low)
		highFirst, highEnd := value(high)
		var gte, lt *big.Int
		switch op {
		case ">":
			gte = lowEnd
		case ">=":
			gte = lowFirst
		case "<":
			lt = highFirst
		case "<=":
			lt = highEnd
		default:
			gte, lt = lowFirst, highEnd
		}
		most := new(big.Int).Add(big.NewInt(math.MaxInt64), big.NewInt(1))
		show := func(n *big.Int) string { return n.String() }
		if row.Time != "" {
			most = nanos(time.Date(10000, 1, 1, 0, 0, 0, 0, time.UTC))
			show = func(n *big.Int) string {
				s, ns := new(big.Int).DivMod(n, big.NewInt(1e9), new(big.Int))
				return time.Unix(s.Int64(), ns.Int64()).UTC().Format(time.RFC3339Nano)
			}
		}
		if lt != nil && lt.Cmp(most) >= 0 {
			lt = nil // no upper bound
		}
		none := gte != nil && (gte.Cmp(most) >= 0 || lt != nil && gte.Cmp(lt) >= 0)
		got := [2]string{}
		for i, n := range []*big.Int{gte, lt} {
			if n != nil && !none {
				got[i] = show(n)
			}
		}
		if none != row.None || got != [2]string{row.GTE, row.LT} {
			t.Errorf("%q: %q, none %v, want %q and %q, none %v", text, got, none, row.GTE, row.LT, row.None)
		}
	}
}

func nanos(t time.Time) *big.Int {
	n := big.NewInt(t.Unix())
	return n.Add(n.Mul(n, big.NewInt(1e9)), big.NewInt(int64(t.Nanosecond())))
}

// TestRefusalClass: text of the form that names nothing is ErrRange and says
// why; any other is ErrForm, a time no clock shows among it.
func TestRefusalClass(t *testing.T) {
	size := func(s string) error { _, _, err := ParseSize(s); return err }
	duration := func(s string) error { _, err := ParseDuration(s); return err }
	at := func(s string) error { _, err := ParseTime(s, time.Time{}); return err }
	for _, c := range []struct {
		parse func(string) error
		text  string
		class error
		says  string
	}{
		{size, "8EiB", ErrRange, "too large"},
		{size, "9223372036854775807.5", ErrRange, "too large"},
		{size, "1\u212a", ErrForm, "want a size"},
		{duration, "106752d", ErrRange, "too long"},
		{duration, "0s", ErrForm, "want a duration above zero"},
		{duration, "0.0000000001s", ErrForm, "want a duration above zero"},
		{duration, "-1h", ErrForm, "want a duration above zero"},
		{at, "now-106752d", ErrRange, "too long"},
		{at, "now-0s", ErrForm, "want a time"},
		{at, "2026-02-29", ErrRange, "2026-02-29 is no such day"},
		{at, "2026-13-01", ErrRange, "2026-13-01 is no such day"},
		{at, "2026-02-30T09:00", ErrRange, "2026-02-30 is no such day"}, // no zone, but no such day first
		{at, "2026-02-29 09:30 UTC", ErrRange, "no such day"},
		{at, "2026-02-30 09:00", ErrForm, "want a time"}, // and none is offered with that day in it
		{at, "2026-12-01T23:59:60Z", ErrForm, "want a time"},
		{at, "2026-12-01T24:00:00Z", ErrForm, "want a time"},
		{at, "2026-12-01T25:00:00Z", ErrForm, "want a time"},
		{at, "2026-12-01T25:00", ErrForm, "want a time"},
		{at, "9999-12-31T23:30:00-01:00", ErrForm, "want a time"},
		{at, "0000-01-01T00:00:00+01:00", ErrForm, "want a time"},
		{at, "2026-12-01T12:00", ErrForm, "a time of day needs its zone: 2026-12-01T12:00:00Z for UTC, or an offset, as 2026-12-01T12:00:00+02:00"},
		{at, "2026-12-01 12:00:00", ErrForm, "a time of day needs its zone: 2026-12-01T12:00:00Z for UTC"},
	} {
		if err := c.parse(c.text); !errors.Is(err, c.class) || !strings.Contains(err.Error(), c.says) {
			t.Errorf("%q: %v, want %v, %q", c.text, err, c.class, c.says)
		}
	}
}

// TestNowIsExact: now is the time it is, to the nanosecond, not the second it
// is in.
func TestNowIsExact(t *testing.T) {
	now := time.Date(2026, 12, 7, 12, 0, 0, 987654321, time.UTC)
	for text, want := range map[string]time.Time{"now": now, "now-1s": now.Add(-time.Second)} {
		if got, err := ParseTime(text, now); err != nil || !got.Start.Equal(want) || !got.Last().Equal(want) {
			t.Errorf("%s: %v to %v, %v", text, got.Start, got.Last(), err)
		}
	}
}

// TestFormatDuration: what Swath prints for a duration, as a flag's default or
// a command to run, is read again as the same one.
func TestFormatDuration(t *testing.T) {
	for d, want := range map[time.Duration]string{10 * time.Minute: "10m", 90 * time.Minute: "1h30m", 30 * time.Second: "30s", 1500 * time.Millisecond: "1.5s", 5 * time.Millisecond: "5ms", 1500: "1.5µs", 1: "1ns", 0: "0"} {
		got := FormatDuration(d)
		back, err := ParseTimeout(got)
		if got != want || d != 0 && (err != nil || back != d) {
			t.Errorf("%d prints as %q, want %q, and reads as %v, %v", d, got, want, back, err)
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

// TestLast: a date covers its day to the last microsecond, a printed minute
// that minute, an instant itself.
func TestLast(t *testing.T) {
	for in, want := range map[string]string{"2026-01-31": "2026-01-31T23:59:59.999999Z", "2026-01-31 12:00 UTC": "2026-01-31T12:00:59.999999Z", "2026-01-31T12:00:00Z": "2026-01-31T12:00:00Z"} {
		at, err := ParseTime(in, time.Time{})
		if err != nil || at.Last().Format(time.RFC3339Nano) != want {
			t.Errorf("%q: %v, %v", in, at.Last(), err)
		}
	}
}
