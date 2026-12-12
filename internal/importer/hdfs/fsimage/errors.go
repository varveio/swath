// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage

import (
	"errors"
	"fmt"
	"strconv"
	"strings"
)

// The error classes. Every error from this package wraps exactly one of
// them, except a callback's own, a context's, the ReaderAt's and one for a
// caller's misuse (a window the image does not declare, a non-positive limit
// or budget). Messages name sections, fields, offsets and counts, never name
// bytes, string-table entries or section payloads.
var (
	// ErrFormat reports an image that breaks the format: bad framing, a
	// truncated or overlapping section, a wrong wire type, a missing
	// required field, trailing bytes or a value out of range.
	ErrFormat = errors.New("malformed fsimage")
	// ErrUnsupported reports a well-formed image this package does not read:
	// an unknown layout version, codec or section, or a string table encoding.
	ErrUnsupported = errors.New("unsupported fsimage")
	// ErrLimit reports an image that exceeds a configured Limits bound.
	ErrLimit = errors.New("fsimage exceeds a limit")
)

func formatErr(format string, args ...any) error {
	return fmt.Errorf("fsimage: "+format+": %w", append(args, ErrFormat)...)
}

func unsupportedErr(format string, args ...any) error {
	return fmt.Errorf("fsimage: "+format+": %w", append(args, ErrUnsupported)...)
}

func limitErr(format string, args ...any) error {
	return fmt.Errorf("fsimage: "+format+": %w", append(args, ErrLimit)...)
}

// recordErr places err at record index i of section name.
type recordErr struct {
	section string
	index   uint64
	err     error
}

func (e *recordErr) Error() string {
	return "fsimage: " + e.section + " record " + strconv.FormatUint(e.index, 10) + ": " +
		strings.TrimPrefix(e.err.Error(), "fsimage: ")
}

func (e *recordErr) Unwrap() error { return e.err }

// quoteName renders an image-supplied identifier (a section or codec name,
// not a path name) for an error: quoted, at most 64 bytes.
func quoteName(s string) string {
	const max = 64
	if len(s) > max {
		return strconv.Quote(s[:max]) + "..."
	}
	return strconv.Quote(s)
}
