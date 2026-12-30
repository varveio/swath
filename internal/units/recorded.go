// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package units

import (
	"math/big"
	"strconv"
	"strings"
	"time"
)

// The readers of what an interrupted run recorded. Swath 0.6.0 read more forms
// than ParseSize, ParseTimeout and ParseTime do, and recorded them as typed: a
// resume reads each as the run that recorded it did. Nothing a person types is
// read here.

// RecordedSize is ParseSize, or what 0.6.0 read: spaces around the number and
// the unit, and a number that starts or ends with its point.
func RecordedSize(text string) (bytes int64, fraction bool, err error) {
	if bytes, fraction, err = ParseSize(text); err == nil {
		return bytes, fraction, nil
	}
	s := strings.ToLower(strings.TrimSpace(text)) // which also makes a K of the Kelvin sign
	i := strings.IndexFunc(s, func(r rune) bool { return r != '.' && (r < '0' || r > '9') })
	if i < 0 {
		i = len(s)
	}
	unit, ok := map[string]int64{"": 1, "b": 1, "k": 1 << 10, "kib": 1 << 10, "kb": 1e3, "m": 1 << 20, "mib": 1 << 20, "mb": 1e6,
		"g": 1 << 30, "gib": 1 << 30, "gb": 1e9, "t": 1 << 40, "tib": 1 << 40, "tb": 1e12}[strings.TrimSpace(s[i:])]
	n, parsed := new(big.Rat).SetString(s[:i])
	if !ok || !parsed {
		return 0, false, err
	}
	if n.Mul(n, new(big.Rat).SetInt64(unit)); !n.IsInt() || !n.Num().IsInt64() {
		return 0, false, err
	}
	return n.Num().Int64(), false, nil
}

// RecordedDuration is ParseTimeout, or what 0.6.0 read: Go's own syntax, with
// d and w besides. It may be zero.
func RecordedDuration(text string) (time.Duration, error) {
	d, err := ParseTimeout(text)
	if err == nil {
		return d, nil
	}
	if !strings.ContainsAny(text, "dw") {
		if d, old := time.ParseDuration(text); old == nil && d >= 0 {
			return d, nil
		}
		return 0, err
	}
	var total time.Duration
	digits := func(r rune) bool { return r == '.' || '0' <= r && r <= '9' }
	for rest := text; rest != ""; {
		i := strings.IndexFunc(rest, func(r rune) bool { return !digits(r) })
		if i <= 0 {
			return 0, err
		}
		j := i + strings.IndexFunc(rest[i:], digits)
		if j < i {
			j = len(rest)
		}
		part := time.Duration(0)
		if day := map[string]time.Duration{"d": 24 * time.Hour, "w": 7 * 24 * time.Hour}[rest[i:j]]; day > 0 {
			f, old := strconv.ParseFloat(rest[:i], 64)
			if f *= float64(day); old != nil || f >= 1<<63 {
				return 0, err
			}
			part = time.Duration(f)
		} else if p, old := time.ParseDuration(rest[:j]); old == nil {
			part = p
		} else {
			return 0, err
		}
		if total+part < total {
			return 0, err
		}
		total, rest = total+part, rest[j:]
	}
	return total, nil
}

// RecordedTime is the instant of a time bound, which a run records as one:
// ParseTime, or what 0.6.0 kept as typed because it had its zone: spaces around
// it, or for the T, a longer fraction or a wider offset, the year 0.
func RecordedTime(text string) (Time, error) {
	t, err := ParseTime(text, time.Time{})
	if err == nil {
		return t, nil
	}
	s := strings.TrimSpace(text)
	if day := len(time.DateOnly); len(s) > day && s[day] == ' ' {
		s = s[:day] + "T" + strings.TrimLeft(s[day:], " ")
	}
	if at, old := time.Parse(time.RFC3339Nano, s); old == nil {
		return instant(at.UTC(), false), nil
	}
	return Time{}, err
}
