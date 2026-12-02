// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package source

import (
	"context"
	"errors"
	"net/url"

	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/reader/listing"
)

// Source is an opened live location, opened by Open or by a provider
// package such as github.com/varveio/swath/source/s3, as the package
// documentation states. The zero Source is not usable.
type Source live.Source

// Page returns the next children of req.Prefix, one level by "/", as
// package listing states: one delimiter listing, the store's retries
// included, and no request per child. Page checks every page before
// returning it as the contract states, and a truncated answer whose
// continuation token is missing is ErrInvalidPage too. A token is bound
// to the source's location: the bucket and what decides which bucket of
// that name it is.
func (s *Source) Page(ctx context.Context, req listing.PageRequest) (listing.Page, error) {
	return (*live.Source)(s).Page(ctx, req)
}

// Lookup says what is at exactly key: present with its entry, absent, or
// unknown with the reason, as package listing states. On S3 a key is
// absent only when HeadObject finds no object and HeadBucket then shows
// the bucket is there; a 403, a missing bucket and a failed probe leave it
// unknown, with the class of the failure as Reason. Each provider package
// says how its store shows a key absent.
func (s *Source) Lookup(ctx context.Context, key []byte) (listing.LookupResult, error) {
	return (*live.Source)(s).Lookup(ctx, key)
}

// Walk hands emit every entry at or under req.Prefix, and every place the
// walk could not read and went on past (an Unread), as package listing
// states; each Unread comes in a batch of its own. A zero req.Workers
// selects the source's default, 64 for an object store.
//
// emit is called from the goroutine that called Walk, one batch at a time,
// and nothing is emitted after Walk returns. When ctx ends, Walk returns
// its error, even when emit has accepted every batch. A panic in the
// walk's workers is returned as an error, which need not match a class;
// a panic in emit is not recovered.
func (s *Source) Walk(ctx context.Context, req listing.WalkRequest, emit func(listing.WalkBatch) error) (listing.WalkSummary, error) {
	return (*live.Source)(s).Walk(ctx, req, emit)
}

// Description holds the request destination and any placement facts the provider supplies.
type Description struct {
	// Location is the provider's lowercase location code.
	Location string
	// LocationKind is the provider's lowercase classification of the placement.
	LocationKind string
	// ExtraLocations lists lowercase members of a dual or multi-region placement.
	ExtraLocations []string
	// RequestURL is the request destination configured for the source. It is nil for a local directory.
	RequestURL *url.URL
}

// Describe returns the source's request destination and reads any placement
// facts the provider supplies. Unavailable facts are empty. A local directory
// has an empty description. Request failures match listing.ErrNotFound for a
// missing bucket, listing.ErrAuth for denied access, or listing.ErrUnavailable
// for other failures. Cancellation returns the context's error.
func (s *Source) Describe(ctx context.Context) (Description, error) {
	d, err := (*live.Source)(s).Describe(ctx)
	return Description(d), err
}

// FailureClass is the class of a placement failure: one of the constants
// below, the labels of the run report.
type FailureClass string

const (
	FailureAuth           FailureClass = "auth"
	FailureAccessDenied   FailureClass = "access_denied"
	FailureThrottle       FailureClass = "throttle"
	FailureTimeout        FailureClass = "timeout"
	FailureParse          FailureClass = "parse"
	FailureUnsupported    FailureClass = "unsupported"
	FailureNotFound       FailureClass = "not_found"
	FailureRegionRedirect FailureClass = "region_redirect"
	FailureOther          FailureClass = "other"
)

// PlacementFailure holds what a failed placement request of Describe
// reveals: no provider text, response body or cause.
type PlacementFailure struct {
	// Status is the answer's numeric HTTP status, or 0 when no answer came.
	Status int
	// Class is the failure's class.
	Class FailureClass
	// Transient says asking again may succeed.
	Transient bool
}

// PlacementFailureDetails returns the details of the placement failure err
// is or wraps, and false for any other error, cancellation included.
// A failure whose cause is a DNS answer keeps a *net.DNSError holding only
// its flags, for errors.As.
func PlacementFailureDetails(err error) (PlacementFailure, bool) {
	var placement interface {
		PlacementFailure() (status int, class string, transient, ok bool)
	}
	if !errors.As(err, &placement) {
		return PlacementFailure{}, false
	}
	status, class, transient, ok := placement.PlacementFailure()
	if !ok {
		return PlacementFailure{}, false
	}

	c := FailureClass(class)
	switch c {
	case FailureAuth, FailureAccessDenied, FailureThrottle, FailureTimeout, FailureParse,
		FailureUnsupported, FailureNotFound, FailureRegionRedirect:
	default:
		c = FailureOther
	}
	return PlacementFailure{Status: status, Class: c, Transient: transient}, true
}

// Close releases what the source holds open, such as its idle
// connections. The source is not used after Close.
func (s *Source) Close() error {
	return (*live.Source)(s).Close()
}
