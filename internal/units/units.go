// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package units reads the SIZE, DURATION and TIME a person types: the one
// parser of every flag, filter and report option that takes one.
//
// The grammar is shared with Varve. testdata/units.jsonl holds it as cases,
// one JSON object a line, in a form another program can read:
//
//	kind      "size", "duration" or "time"
//	input     the text
//	now       what now is, for a time that counts back from it (RFC 3339)
//	accepted  whether the text is taken
//	value     if it is: whole bytes, seconds, or the instant in UTC, as text
//	fraction  true if a size left a fraction of a byte, which value drops
//	end       of a date: the instant its day ends, which is not in it
//	error     if it is not: "form" (not written as the grammar says) or
//	          "range" (written so, but no size, duration or time there is)
//
// What Swath reads beyond the shared grammar is in this package's tests and
// each function's comment.
package units

import (
	"errors"
	"fmt"
	"math/big"
	"regexp"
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

// number is digits with at most one point among or beside them. Its digits
// are read exactly (big.Rat), never as a float.
const number = `([0-9]+(?:\.[0-9]*)?|\.[0-9]+)`

const (
	// wantSize says what a SIZE is, with values that are taken.
	wantSize     = "want a size such as 1K, 1.5GiB or 256MB: bytes, or K, M, G, T, KiB, MiB, GiB, TiB (binary) or KB, MB, GB, TB (decimal)"
	wantDuration = "want a duration such as 90s, 1h30m, 1.5d or 2w"
	noNegative   = "a duration is not negative; " + wantDuration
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

var sizeForm = regexp.MustCompile(`^` + number + `\s*(?:([kmgtpe])(i?b)?|b)?$`)

// ParseSize reads a number and an optional unit, in any case: B or none is
// bytes; K, M, G, T, P, E and KiB … EiB are powers of 1024, as every size
// Swath prints is; KB … EB are powers of 1000. It returns the whole bytes and
// whether a fraction of a byte was left, as 1.1K, 1126.4 bytes, leaves one. A
// size of 8EiB or more is refused.
func ParseSize(text string) (bytes int64, fraction bool, err error) {
	m := sizeForm.FindStringSubmatch(strings.ToLower(strings.TrimSpace(text)))
	if m == nil {
		return 0, false, refuse(ErrForm, wantSize)
	}
	n, ok := new(big.Rat).SetString(m[1])
	if !ok {
		return 0, false, refuse(ErrForm, wantSize)
	}
	if m[2] != "" {
		base := int64(1024)
		if m[3] == "b" {
			base = 1000
		}
		power := int64(strings.Index("kmgtpe", m[2]) + 1)
		n.Mul(n, new(big.Rat).SetInt(new(big.Int).Exp(big.NewInt(base), big.NewInt(power), nil)))
	}
	whole := new(big.Int).Quo(n.Num(), n.Denom())
	if !whole.IsInt64() {
		return 0, false, refuse(ErrRange, "want a size below 8EiB")
	}
	return whole.Int64(), !n.IsInt(), nil
}

// durationUnits are DURATION's units. Those below a second are Swath's own,
// for the timeouts of single requests: the shared cases say nothing of them.
var durationUnits = map[string]time.Duration{
	"ns": time.Nanosecond, "us": time.Microsecond, "µs": time.Microsecond, "ms": time.Millisecond,
	"s": time.Second, "m": time.Minute, "h": time.Hour, "d": 24 * time.Hour, "w": 7 * 24 * time.Hour,
}

var durationPart = regexp.MustCompile(`^` + number + `(ns|us|µs|ms|s|m|h|d|w)`)

// ParseDuration adds numbers with units, s, m, h, d (24 hours) or w (7
// days), as 90s, 1h30m, 1.5d. It also reads ms, us, µs and ns, and a bare 0,
// which turns a limit off.
func ParseDuration(text string) (time.Duration, error) {
	if text == "0" {
		return 0, nil
	}
	total := new(big.Rat)
	if strings.HasPrefix(text, "-") {
		return 0, refuse(ErrForm, noNegative)
	}
	for rest := text; rest != "" || text == ""; {
		m := durationPart.FindStringSubmatch(rest)
		if m == nil {
			return 0, refuse(ErrForm, wantDuration)
		}
		n, ok := new(big.Rat).SetString(m[1])
		if !ok {
			return 0, refuse(ErrForm, wantDuration)
		}
		total.Add(total, n.Mul(n, new(big.Rat).SetInt64(int64(durationUnits[m[2]]))))
		rest = rest[len(m[0]):]
	}
	whole := new(big.Int).Quo(total.Num(), total.Denom())
	if !whole.IsInt64() {
		return 0, refuse(ErrRange, "want a duration below 292 years")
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

// Time is a TIME: an instant, or a date, which is its whole day in UTC.
type Time struct {
	Start time.Time // the instant, or the start of the day
	End   time.Time // of a date: the start of the next day; else zero
	// Relative says that the text counts back from now, and means another
	// instant when it is read again. Absolute text can be recorded.
	Relative bool
}

// Last is the last instant t covers, to the microsecond, as rows hold times.
func (t Time) Last() time.Time {
	if t.End.IsZero() {
		return t.Start
	}
	return t.End.Add(-time.Microsecond)
}

var (
	dateForm    = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}$`)
	instantForm = regexp.MustCompile(`^[0-9]{4}-[0-9]{2}-[0-9]{2}[T ][0-9]{2}:[0-9]{2}:[0-9]{2}(?:\.[0-9]+)?(?:Z|[+-][0-9]{2}:[0-9]{2})$`)
	noZoneForm  = regexp.MustCompile(`^([0-9]{4}-[0-9]{2}-[0-9]{2})[T ]+([0-9]{2}:[0-9]{2})(:[0-9]{2}(?:\.[0-9]+)?)?$`)
)

// ParseTime reads an RFC 3339 time, a date (its day in UTC, whatever the
// local zone), now, or now-DURATION. It also reads a DURATION alone, that
// long before now, and a space for RFC 3339's T. A time of day without a
// zone is refused: it would be another instant on another machine.
func ParseTime(text string, now time.Time) (Time, error) {
	s := strings.TrimSpace(text)
	switch {
	case dateForm.MatchString(s):
		day, err := time.Parse(time.DateOnly, s)
		if err != nil {
			return Time{}, refuse(ErrRange, "no such date; %s", wantTime)
		}
		return Time{Start: day, End: day.AddDate(0, 0, 1)}, nil
	case instantForm.MatchString(s):
		at, err := time.Parse(time.RFC3339Nano, s[:len(time.DateOnly)]+"T"+s[len(time.DateOnly)+1:])
		if err != nil || at.UTC().Year() < 0 || at.UTC().Year() > 9999 {
			return Time{}, refuse(ErrRange, "no such time; %s", wantTime)
		}
		return Time{Start: at.UTC()}, nil
	}
	if m := noZoneForm.FindStringSubmatch(s); m != nil {
		if m[3] == "" {
			m[3] = ":00"
		}
		at := m[1] + "T" + m[2] + m[3]
		return Time{}, refuse(ErrForm, "a time of day needs its zone: %sZ for UTC, or an offset, as %s+02:00", at, at)
	}
	before, back := strings.CutPrefix(s, "now-")
	if s == "now" {
		before = "0"
	}
	d, err := ParseDuration(before)
	switch {
	case errors.Is(err, ErrRange):
		return Time{}, err
	case err != nil, s == "0" || back && before == "0": // a bare 0 is no time
		return Time{}, refuse(ErrForm, wantTime)
	}
	return Time{Start: now.Add(-d).UTC(), Relative: true}, nil
}
