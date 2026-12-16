// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3inventory

import (
	"fmt"
	"strings"
	"time"
	"unicode/utf8"
	"unsafe"

	"github.com/varveio/swath/internal/importer"
)

// MaxKeyBytes is the longest S3 key: the schemas' key cap.
const MaxKeyBytes = 1024

// arena holds the bytes of a batch's strings: a row's strings view it, so
// a batch is a few allocations, and stays valid while any row of it does.
type arena struct{ buf []byte }

const arenaChunk = 256 << 10

// str copies b into the arena and returns a string viewing the copy.
func (a *arena) str(b []byte) string {
	if len(b) == 0 {
		return ""
	}
	if cap(a.buf)-len(a.buf) < len(b) {
		a.buf = make([]byte, 0, max(arenaChunk, len(b)))
	}
	at := len(a.buf)
	a.buf = append(a.buf, b...)
	return unsafe.String(&a.buf[at], len(b))
}

// percentDecode decodes an S3 Inventory CSV key once: RFC 3986
// percent-decoding, so %2B is '+' and a literal '+' stays '+' (it is not a
// form's space). A '%' not followed by two hex digits is refused. dst is
// reused for the result; s itself is returned when it holds no '%'.
func percentDecode(dst, s []byte) ([]byte, error) {
	i := 0
	for i < len(s) && s[i] != '%' {
		i++
	}
	if i == len(s) {
		return s, nil
	}
	dst = append(dst[:0], s[:i]...)
	for ; i < len(s); i++ {
		c := s[i]
		if c != '%' {
			dst = append(dst, c)
			continue
		}
		hi, lo := unhex(s, i+1), unhex(s, i+2)
		if hi < 0 || lo < 0 {
			return nil, fmt.Errorf("%w: key %.64q: '%%' at byte %d is not followed by two hex digits", importer.ErrMalformed, s, i)
		}
		dst = append(dst, byte(hi<<4|lo))
		i += 2
	}
	return dst, nil
}

// unhex is s[i]'s value as a hex digit, -1 when it is none (or past s).
func unhex(s []byte, i int) int {
	if i >= len(s) {
		return -1
	}
	switch c := s[i]; {
	case '0' <= c && c <= '9':
		return int(c - '0')
	case 'a' <= c && c <= 'f':
		return int(c-'a') + 10
	case 'A' <= c && c <= 'F':
		return int(c-'A') + 10
	}
	return -1
}

// checkKey refuses a key a dataset cannot hold: empty (KEY-2), not UTF-8
// (KEY-6), or over MaxKeyBytes.
func checkKey(k string) error {
	switch {
	case len(k) == 0:
		return fmt.Errorf("%w: empty key", importer.ErrMalformed)
	case len(k) > MaxKeyBytes:
		return fmt.Errorf("%w: key of %d bytes (S3's limit is %d): %.64q", importer.ErrMalformed, len(k), MaxKeyBytes, k)
	case !utf8.ValidString(k):
		return fmt.Errorf("%w: key is not UTF-8: %.64q", importer.ErrMalformed, k)
	}
	return nil
}

// stripQuotes removes one pair of surrounding double quotes.
func stripQuotes(s []byte) []byte {
	if len(s) >= 2 && s[0] == '"' && s[len(s)-1] == '"' {
		return s[1 : len(s)-1]
	}
	return s
}

// parseTime reads an inventory time, as S3 writes it (RFC 3339:
// 2023-12-05T00:52:45.000Z, or with an offset of at most 23:59), as UTC
// epoch microseconds, truncating below a microsecond, without allocating.
// Any other text is refused, as the SQL path (csvTypes) refuses it.
func parseTime(b []byte) (int64, error) {
	if us, ok := rfc3339(b); ok {
		return us, nil
	}
	return 0, fmt.Errorf("%w: time %.40q is not RFC 3339", importer.ErrMalformed, b)
}

// rfc3339 parses YYYY-MM-DDTHH:MM:SS[.fraction](Z|+HH:MM|-HH:MM).
func rfc3339(b []byte) (int64, bool) {
	if len(b) < 20 || b[4] != '-' || b[7] != '-' || b[10] != 'T' || b[13] != ':' || b[16] != ':' {
		return 0, false
	}
	num := func(s []byte) (int, bool) {
		n := 0
		for _, c := range s {
			if c < '0' || c > '9' {
				return 0, false
			}
			n = n*10 + int(c-'0')
		}
		return n, true
	}
	end, off := len(b)-1, 0 // the zone's start; its offset east of UTC in seconds
	if b[end] != 'Z' {
		end = len(b) - 6
		if end < 19 || b[end] != '+' && b[end] != '-' || b[end+3] != ':' {
			return 0, false
		}
		oh, ok1 := num(b[end+1 : end+3])
		om, ok2 := num(b[end+4:])
		if !ok1 || !ok2 || oh > 23 || om > 59 {
			return 0, false
		}
		if off = (oh*60 + om) * 60; b[end] == '-' {
			off = -off
		}
	}
	y, ok1 := num(b[0:4])
	mo, ok2 := num(b[5:7])
	d, ok3 := num(b[8:10])
	h, ok4 := num(b[11:13])
	mi, ok5 := num(b[14:16])
	s, ok6 := num(b[17:19])
	if !(ok1 && ok2 && ok3 && ok4 && ok5 && ok6) || mo < 1 || mo > 12 || d < 1 || d > 31 || h > 23 || mi > 59 || s > 59 {
		return 0, false
	}
	frac := b[19:end]
	us := 0
	if len(frac) > 0 {
		if frac[0] != '.' || len(frac) < 2 {
			return 0, false
		}
		digits := frac[1:]
		for i, c := range digits {
			if c < '0' || c > '9' {
				return 0, false
			}
			if i < 6 {
				us = us*10 + int(c-'0')
			}
		}
		for i := len(digits); i < 6; i++ {
			us *= 10
		}
	}
	t := time.Date(y, time.Month(mo), d, h, mi, s, 0, time.UTC)
	if t.Day() != d { // February 30th and the like
		return 0, false
	}
	return (t.Unix()-int64(off))*1_000_000 + int64(us), true
}

// parseBool reads an inventory flag: true or false, its letters in any
// case, ASCII only (as SQL's lower reads them: EqualFold alone would take
// the long s, U+017F, for an s).
func parseBool(b []byte) (bool, error) {
	switch {
	case len(b) == len("true") && strings.EqualFold(string(b), "true"):
		return true, nil
	case len(b) == len("false") && strings.EqualFold(string(b), "false"):
		return false, nil
	}
	return false, fmt.Errorf("%w: flag %.20q is neither true nor false", importer.ErrMalformed, b)
}

// entry is one inventory entry as read, before the rules (rules.apply):
// its row, its bucket, and whether its flags were null.
type entry struct {
	row          Row
	bucket       string
	latestNull   bool
	markerNull   bool
	hasLatestCol bool
	hasMarkerCol bool
}

// rules are what an entry must satisfy, and how it is normalized, for the
// dataset: its bucket the inventory's, its flags not null where the
// inventory has them, a current-objects import keeping only latest
// non-delete-marker entries, a versions import requiring both flags and
// nulling a delete marker's size, and only keys under the prefix (--prefix)
// kept. Every entry is checked, also one outside the prefix. Verbatim rows
// (a dataset part's, read back) are only checked.
type rules struct {
	bucket   string
	prefix   string
	versions bool
}

// apply normalizes e in place and reports whether it is kept: checked as
// every entry is, then left out when its key is not under the prefix.
func (r *rules) apply(e *entry, verbatim bool) (bool, error) {
	keep, err := r.normalize(e, verbatim)
	return keep && strings.HasPrefix(e.row.Key, r.prefix), err
}

// normalize checks e and normalizes it in place, the prefix aside, and
// reports whether it is kept.
func (r *rules) normalize(e *entry, verbatim bool) (bool, error) {
	if err := checkKey(e.row.Key); err != nil {
		return false, err
	}
	if !verbatim && e.bucket != "" && r.bucket != "" && e.bucket != r.bucket {
		return false, fmt.Errorf("%w: key %.64q is listed in bucket %q, the inventory's is %q", importer.ErrMalformed, e.row.Key, e.bucket, r.bucket)
	}
	o := &e.row.Data
	if o.HasSize && o.Size < 0 {
		return false, fmt.Errorf("%w: key %.64q: size %d", importer.ErrMalformed, e.row.Key, o.Size)
	}
	if !r.versions {
		switch {
		case e.hasLatestCol && e.latestNull:
			return false, fmt.Errorf("%w: key %.64q: is_latest is null", importer.ErrMalformed, e.row.Key)
		case e.hasMarkerCol && e.markerNull:
			return false, fmt.Errorf("%w: key %.64q: is_delete_marker is null", importer.ErrMalformed, e.row.Key)
		case e.hasLatestCol && !o.IsLatest, e.hasMarkerCol && o.DeleteMarker:
			return false, nil
		}
		o.VersionID, o.IsLatest, o.DeleteMarker = "", false, false
		return true, nil
	}
	switch {
	case !e.hasLatestCol || e.latestNull:
		return false, fmt.Errorf("%w: key %.64q: is_latest is null", importer.ErrMalformed, e.row.Key)
	case !e.hasMarkerCol || e.markerNull:
		return false, fmt.Errorf("%w: key %.64q: is_delete_marker is null", importer.ErrMalformed, e.row.Key)
	}
	if o.DeleteMarker {
		o.Size, o.HasSize = 0, false // a delete marker has no size, whatever the inventory says
	}
	return true, nil
}
