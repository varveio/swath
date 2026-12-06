// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package places is how a manifest records the places a read could not
// read and went on past (reader.Unread): a refreshed range's
// (refreshed_ranges[].unread) and a listing's (coverage.unread). Both
// keep a place by its key and its reason's class, and bound what they
// list by MaxListed places and their bytes (Bytes).
package places

import (
	"bytes"
	"encoding/base64"
	"errors"
	"slices"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// MaxListed is the most places one read records; past it, a manifest
// records their count alone (unread_truncated).
const MaxListed = 1000

// ReasonOf is the manifest's reason for an Unread's: its class.
func ReasonOf(err error) reader.UnreadReason {
	for _, c := range []struct {
		class  error
		reason reader.UnreadReason
	}{
		{listing.ErrOtherDevice, reader.UnreadOtherDevice},
		{listing.ErrAuth, reader.UnreadPermissionDenied},
		{listing.ErrNotDirectory, reader.UnreadNotDirectory},
		{listing.ErrUnsupported, reader.UnreadUnsupported},
		{listing.ErrUnavailable, reader.UnreadIOError},
	} {
		if errors.Is(err, c.class) {
			return c.reason
		}
	}
	return reader.UnreadOther
}

// Bytes is at least the bytes u takes in a manifest's list as it is
// published: its members, compact, and the indentation and line breaks a
// published manifest puts around them (indent), at the depth of a
// refreshed range's place, the deepest.
func Bytes(u reader.Unread) int {
	const member = len(`{"key_base64":"","reason":""},`)
	return member + indent + base64.StdEncoding.EncodedLen(len(u.Key)) + len(u.Reason)
}

// indent bounds what indentation by two spaces adds to a place: line
// breaks before its members, indented up to 16 spaces, and before its
// braces, up to 14, and a space after each colon: 2*(1+16) + 2*(1+14) + 2.
// A refreshed range's place, the deepest, takes 58.
const indent = 66

// Sorted is us in key order, each key once (the first of a key's), as a
// manifest lists them: a listing's workers hand them on in no order.
func Sorted(us []reader.Unread) []reader.Unread {
	slices.SortStableFunc(us, func(a, b reader.Unread) int { return bytes.Compare(a.Key, b.Key) })
	return slices.CompactFunc(us, func(a, b reader.Unread) bool { return bytes.Equal(a.Key, b.Key) })
}
