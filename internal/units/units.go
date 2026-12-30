// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package units reads the SIZE, DURATION and TIME a person types: the one
// parser of every flag, filter and report option that takes one.
//
// The grammar is shared with Varve: testdata/quantities.golden.json is
// Varve's table of cases, byte for byte, and ParseSize, ParseDuration and
// ParseTime read exactly what it accepts:
//
//	size     = number, [[" "], sizeunit]
//	sizeunit = "B" | ("K" | "M" | "G" | "T" | "P" | "E"), ["B" | "iB"]   in any case
//	duration = part, {[" "], part}
//	part     = number, [" "], ("s" | "m" | "h" | "d" | "w")
//	time     = date | date " HH:MM UTC" | RFC 3339 instant | "now" | "now-" duration
//	number   = digits, ["." digits]
//
// No other space, sign or exponent is read. What Swath's flags read besides,
// each stated in its help, is in testdata/swath.json: ParseTimeout and
// ParseBound.
package units

import (
	"errors"
	"fmt"
	"maps"
	"math"
	"math/big"
	"regexp"
	"slices"
	"strconv"
	"strings"
	"time"
)

// ErrForm and ErrRange class a refusal (errors.Is): text that is not in the
// grammar, and text that is but names nothing a flag can hold.
var (
	ErrForm  = errors.New("not of the form")
	ErrRange = errors.New("out of range")
)

// refusal is an error for the person who typed the value, of a class.
type refusal struct {
	class error
	msg   string
}

func (r *refusal) Error() string { return r.msg }
func (r *refusal) Unwrap() error { return r.class }

func refuse(class error, format string, a ...any) error {
	return &refusal{class, fmt.Sprintf(format, a...)}
}

// number is digits, with a point only between two of them. Its digits are
// read exactly (big.Rat), never as a float.
const number = `([0-9]+(?:\.[0-9]+)?)`

const (
	// wantSize says what a SIZE is, with values that are taken.
	wantSize     = "want a size such as 1K, 1.5GiB or 256MB: bytes, or K, M, G, T, KiB, MiB, GiB, TiB (binary) or KB, MB, GB, TB (decimal)"
	wantDuration = "want a duration above zero, such as 90s, 1h30m, 1.5d or 2w"
	wantTime     = "want a time such as 2026-01-01 (the day in UTC), 2026-01-01T12:00:00Z or now-7d"
)

// FormatSize is n bytes as a person would type it: 64MiB, 1GiB, or the bytes.
func FormatSize(n int64) string {
	for _, u := range []struct {
		name  string
		shift uint
	}{{"GiB", 30}, {"MiB", 20}, {"KiB", 10}} {
		if n != 0 && n%(1<<u.shift) == 0 {
			return strconv.FormatInt(n>>u.shift, 10) + u.name
		}
	}
	return strconv.FormatInt(n, 10)
}

var sizeForm = regexp.MustCompile(`^` + number + `(?: ?(?:([KMGTPEkmgtpe])([Ii]?[Bb])?|[Bb]))?$`)

// ParseSize reads a number and an optional unit, in any case: B or none is
// bytes; K, M, G, T, P, E and KiB … EiB are powers of 1024, as every size
// Swath prints is; KB … EB are powers of 1000. It returns the whole bytes and
// whether a fraction of a byte was left, as 1.1K, 1126.4 bytes, leaves one. A
// size above the largest int64 is refused, by a fraction of a byte too.
func ParseSize(text string) (bytes int64, fraction bool, err error) {
	m := sizeForm.FindStringSubmatch(text)
	if m == nil {
		return 0, false, refuse(ErrForm, wantSize)
	}
	n, ok := new(big.Rat).SetString(m[1])
	if !ok {
		return 0, false, refuse(ErrForm, wantSize)
	}
	if m[2] != "" {
		base := int64(1024)
		if len(m[3]) == 1 {
			base = 1000
		}
		power := int64(strings.Index("KMGTPE", strings.ToUpper(m[2])) + 1)
		n.Mul(n, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(base), big.NewInt(power), nil)))
	}
	whole := new(big.Int).Quo(n.Num(), n.Denom())
	if !whole.IsInt64() || whole.Int64() == math.MaxInt64 && !n.IsInt() {
		return 0, false, refuse(ErrRange, "too large: want a size below 8EiB")
	}
	return whole.Int64(), !n.IsInt(), nil
}

// durationForm is DURATION's parts: their units, and one part of the text.
type durationForm struct {
	units map[string]time.Duration
	part  *regexp.Regexp
	want  string
}

func newDurationForm(want string, units map[string]time.Duration) durationForm {
	part := regexp.MustCompile(`^ ?` + number + ` ?(` + strings.Join(slices.Sorted(maps.Keys(units)), "|") + `)`)
	part.Longest() // 5ms is not 5m and an s
	return durationForm{units, part, want}
}

var (
	durations = newDurationForm(wantDuration, map[string]time.Duration{
		"s": time.Second, "m": time.Minute, "h": time.Hour, "d": 24 * time.Hour, "w": 7 * 24 * time.Hour})
	timeouts = newDurationForm(wantDuration+" (or in ms, us or ns)", map[string]time.Duration{
		"ns": time.Nanosecond, "us": time.Microsecond, "\u00b5s": time.Microsecond, "\u03bcs": time.Microsecond, "ms": time.Millisecond,
		"s": time.Second, "m": time.Minute, "h": time.Hour, "d": 24 * time.Hour, "w": 7 * 24 * time.Hour})
)

// ParseDuration adds numbers with units, s, m, h, d (24 hours) or w (7
// days), as 90s, 1h30m, 1h 30m, 1.5d, rounded down to the nanosecond. A total
// of none is refused: a flag that takes 0 for off says so and reads it itself.
func ParseDuration(text string) (time.Duration, error) { return durations.parse(text) }

// ParseTimeout is ParseDuration that also reads ms, us, µs and ns, for the
// flags that limit or space a run's own work (a request's timeout). A filter
// or a TIME takes none of them.
func ParseTimeout(text string) (time.Duration, error) { return timeouts.parse(text) }

func (f durationForm) parse(text string) (time.Duration, error) {
	if text == "" || text[0] == ' ' {
		return 0, refuse(ErrForm, "%s", f.want)
	}
	total := new(big.Rat)
	for text != "" {
		m := f.part.FindStringSubmatch(text)
		if m == nil {
			return 0, refuse(ErrForm, "%s", f.want)
		}
		n, ok := new(big.Rat).SetString(m[1])
		if !ok {
			return 0, refuse(ErrForm, "%s", f.want)
		}
		total.Add(total, n.Mul(n, new(big.Rat).SetInt64(int64(f.units[m[2]]))))
		text = text[len(m[0]):]
	}
	whole := new(big.Int).Quo(total.Num(), total.Denom())
	switch {
	case whole.Sign() == 0:
		return 0, refuse(ErrForm, "%s", f.want)
	case !whole.IsInt64():
		return 0, refuse(ErrRange, "too long: want a duration below 292 years")
	}
	return time.Duration(whole.Int64()), nil
}

// FormatDuration is d as a person would type it: 10m, 1h30m, 30s, 0.
func FormatDuration(d time.Duration) string {
	s := d.String()
	if strings.HasSuffix(s, "m0s") {
		s = s[:len(s)-2]
	}
	if strings.HasSuffix(s, "h0m") {
		s = s[:len(s)-2]
	}
	if s == "0s" {
		return "0"
	}
	return s
}

// Time is a TIME: the span it stands for, in UTC. A date is its whole day, a
// minute as Varve prints one (2026-01-01 09:30 UTC) that minute, and any other
// text an instant, a nanosecond long.
type Time struct {
	Start time.Time // its first instant
	End   time.Time // the first instant after it; past year 9999, no bound
	// Relative says that the text counts back from now, and means another
	// instant when it is read again. Absolute text can be recorded.
	Relative bool
}

// Instant reports whether t is one instant, not a day or a minute.
func (t Time) Instant() bool { return t.End.Sub(t.Start) == time.Nanosecond }

// Last is the last instant t covers; of a day or a minute, to the
// microsecond, as rows hold times.
func (t Time) Last() time.Time {
	if t.Instant() {
		return t.Start
	}
	return t.End.Add(-time.Microsecond)
}

var (
	// dayForm starts every TIME that begins with a day the calendar must have.
	dayForm     = regexp.MustCompile(`^([0-9]{4}-[0-9]{2}-[0-9]{2})(?:$|[Tt]| [0-9]{2}:[0-9]{2} UTC$)`)
	minuteForm  = regexp.MustCompile(`^([0-9]{4}-[0-9]{2}-[0-9]{2}) ([0-9]{2}:[0-9]{2}) UTC$`)
	instantForm = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}[Tt][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]{1,9})?(?:[Zz]|[+-](?:[01][0-9]|2[0-3]):[0-5][0-9])$`)
	noZoneForm  = regexp.MustCompile(`^([0-9]{4}-[0-9]{2}-[0-9]{2})[Tt ]([0-9]{2}:[0-9]{2})(:[0-9]{2}(?:\.[0-9]{1,9})?)?$`)
)

// ParseTime reads a date (its day in UTC, whatever the local zone), a minute
// as Varve prints one (2026-01-01 09:30 UTC), an RFC 3339 time, now, or
// now-DURATION. A time of day without a zone is refused: it would be another
// instant on another machine.
func ParseTime(text string, now time.Time) (Time, error) {
	if text == "now" {
		return instant(now, true), nil
	}
	if ago, ok := strings.CutPrefix(text, "now-"); ok {
		d, err := ParseDuration(ago)
		if err != nil {
			return Time{}, timeRefusal(err)
		}
		return instant(now.Add(-d), true), nil
	}
	if m := dayForm.FindStringSubmatch(text); m != nil {
		day, err := time.Parse(time.DateOnly, m[1])
		if day.Year() == 0 && err == nil {
			return Time{}, refuse(ErrForm, wantTime) // years are 0001 to 9999
		}
		if err != nil {
			return Time{}, refuse(ErrRange, "%s is no such day; %s", m[1], wantTime)
		}
		if text == m[1] {
			return Time{Start: day, End: day.AddDate(0, 0, 1)}, nil
		}
	}
	if m := minuteForm.FindStringSubmatch(text); m != nil {
		if at, err := time.Parse(time.DateOnly+" 15:04", m[1]+" "+m[2]); err == nil {
			return Time{Start: at, End: at.Add(time.Minute)}, nil
		}
	}
	if instantForm.MatchString(text) {
		at, err := time.Parse(time.RFC3339Nano, strings.ToUpper(text))
		if at = at.UTC(); err == nil && at.Year() >= 1 && at.Year() <= 9999 {
			return instant(at, false), nil
		}
	}
	if m := noZoneForm.FindStringSubmatch(text); m != nil {
		if m[3] == "" {
			m[3] = ":00"
		}
		at := m[1] + "T" + m[2] + m[3]
		if _, err := time.Parse(time.RFC3339Nano, at+"Z"); err == nil {
			return Time{}, refuse(ErrForm, "a time of day needs its zone: %sZ for UTC, or an offset, as %s+02:00", at, at)
		}
	}
	return Time{}, refuse(ErrForm, wantTime)
}

// ParseBound is ParseTime for a flag whose name says which way it reads, as
// --modified-since does: it also reads a DURATION alone, 7d, as now-7d.
func ParseBound(text string, now time.Time) (Time, error) {
	d, err := ParseDuration(text)
	switch {
	case err == nil:
		return instant(now.Add(-d), true), nil
	case errors.Is(err, ErrRange):
		return Time{}, err
	}
	return ParseTime(text, now)
}

func instant(at time.Time, relative bool) Time {
	at = at.UTC()
	return Time{Start: at, End: at.Add(time.Nanosecond), Relative: relative}
}

// timeRefusal is the refusal of now-DURATION for its DURATION's: too long, or
// text that is no TIME.
func timeRefusal(err error) error {
	if errors.Is(err, ErrRange) {
		return err
	}
	return refuse(ErrForm, wantTime)
}
