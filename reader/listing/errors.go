// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package listing

import "errors"

// The error classes. A call that fails returns an error that matches its
// class with errors.Is, and may wrap a cause beside it. An answer's
// unknown key is a LookupUnknown with its class as the Reason, and a place
// a walk could not read an Unread with its class as the Reason. An ended
// ctx's errors match no class. Two errors of Walk need not match one: an
// error returned by the caller's own emit, which Walk returns as it is,
// and a panic a live walk recovered inside its workers, which Walk returns
// as an error.
var (
	// ErrInvalidRequest is a request that breaks this contract: a key or
	// prefix of the wrong form, a NUL in a key, a Limit that is not
	// positive, a negative number of workers. It is refused before any
	// request. It is also a source configured wrongly for a location that
	// exists, which the store tells: an S3 bucket reached through another
	// region than its own.
	ErrInvalidRequest = errors.New("listing: invalid request")
	// ErrInvalidToken is a page token issued for another source,
	// inventory or prefix, or of a version the backend does not read. It is refused before any request.
	ErrInvalidToken = errors.New("listing: invalid page token")
	// ErrNotFound is a location the call needs that does not exist: the
	// bucket or container, a local root, or a local directory to page or
	// walk. A missing key is LookupAbsent, never this error.
	ErrNotFound = errors.New("listing: not found")
	// ErrNotDirectory is a local prefix that names an entry other than a
	// directory.
	ErrNotDirectory = errors.New("listing: not a directory")

	// ErrLink indicates that a path component was a symbolic link or, on
	// Windows, a reparse point that is not followed.
	ErrLink = errors.New("listing: link not followed")

	// ErrOtherDevice is a local prefix beyond the source's filesystem
	// boundary: another device, or on macOS another containing volume.
	ErrOtherDevice = errors.New("listing: on another device")
	// ErrAuth is a credential that does not load or that the store
	// refuses, or an access denial.
	ErrAuth = errors.New("listing: not authorized")
	// ErrUnsupported is a question the backend cannot answer for this
	// source, such as a page of an inventory of versions; a source it
	// refuses to open, such as an S3 directory bucket; or a request the
	// store refuses with an answer of no other class, such as an HTTP 400.
	ErrUnsupported = errors.New("listing: unsupported")
	// ErrInvalidPage is a page from the store that breaks the contract a
	// Page states, or a continuation token from the store that repeats
	// the one sent.
	ErrInvalidPage = errors.New("listing: invalid page from the store")
	// ErrOutOfScope is a question outside an inventory's scope, which the
	// inventory cannot answer: unknown there, never absent.
	ErrOutOfScope = errors.New("listing: outside the inventory's scope")
	// ErrUnavailable is a store that could not be reached, kept failing or
	// kept pushing back past the retry budget: network errors, timeouts,
	// server errors, throttling.
	ErrUnavailable = errors.New("listing: unavailable")
)

// Reasons for a refusal. In this package's calls an error that matches one
// matches ErrUnsupported too. They tell apart refusals a program answers
// differently, whose messages may change in any release. A refusal of any
// other kind matches ErrUnsupported alone.
var (
	// ErrUnorderedLevel is a page of a level that the store does not
	// promise in byte order, as a Page does, and that is longer than the
	// one answer that could be sorted: its order broke, or cannot be
	// relied on. Walk can still list what is under it.
	ErrUnorderedLevel = errors.New("listing: level not in byte order")
	// ErrNotFlat is an Azure storage account whose namespace is
	// hierarchical, where the call takes only a flat one, or cannot be
	// established, where the call needs to know.
	ErrNotFlat = errors.New("listing: namespace not flat")
)
