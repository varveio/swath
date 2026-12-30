// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package source defines the contract between listing providers and the
// ordering stage. A provider describes its namespace as a tree of ranges R;
// each range yields rows (a key and the provider's payload P) and child
// ranges in ascending key order.
package source

import (
	"context"
	"errors"
	"net/url"
	"strings"
	"unicode"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader/listing"
)

// ErrProtocol marks a violation of the listing contract that the engine
// cannot recover from (keys out of order or repeated, a
// repeated continuation token, a page outside its range): the run fails,
// and its journal marks it unresumable, since a resume would walk back into
// the same service.
var ErrProtocol = errors.New("protocol violation")

// ErrOmitted marks a listing the service broke by omission: a page said
// the listing ends while a key after it, listed elsewhere in the run,
// still exists. The run fails before declaring the range's end; unlike a
// protocol violation its journal stays resumable (a resume lists the range
// again, and checks it again).
var ErrOmitted = errors.New("the service omitted keys")

// ErrUnsupported marks a source the tool refuses before listing (an S3
// directory bucket or an Azure listing mode that cannot serve the request).
// Admission may make requests to establish whether the source is supported.
var ErrUnsupported = errors.New("unsupported source")

// ErrAboveScope marks the reason of a place a listing could not read
// (listing.Unread) whose directory stands for one above the listing's
// own, which it could not open on the way down: everything in its scope
// is missing, and the directory named is not the one that failed. A
// refresh refuses such a read.
var ErrAboveScope = errors.New("a directory above the listing's could not be opened")

// Violation marks err as a protocol violation (errors.Is ErrProtocol),
// keeping its message and its own chain.
func Violation(err error) error { return marked{err, ErrProtocol} }

// Omitted marks err as an omission (errors.Is ErrOmitted), keeping its
// message.
func Omitted(err error) error { return marked{err, ErrOmitted} }

// Unsupported marks err as an unsupported source (errors.Is
// ErrUnsupported), keeping its message.
func Unsupported(err error) error { return marked{err, ErrUnsupported} }

// Because marks err with a reason for a refusal
// (listing.ErrUnorderedLevel, listing.ErrNotFlat), keeping its message and
// its own chain.
func Because(reason, err error) error { return marked{err, reason} }

// marked is an error that is also its mark.
type marked struct {
	error
	mark error
}

func (m marked) Unwrap() error        { return m.error }
func (m marked) Is(target error) bool { return target == m.mark }

// PlacementOf reads one node of an error tree: the status, class and
// transience of the sanitized placement failure the node is, and false
// for any other node. objhttp, which builds that failure, sets it.
var PlacementOf func(node error) (status int, class string, transient, ok bool)

// PlacementDetails returns the details of the first placement failure
// (PlacementOf) in err's tree, walking Unwrap() error and Unwrap() []error;
// ok is false when the tree holds none. No method of a node other than
// Unwrap takes part, so no error answers for another. The walk is depth
// first and left to right, without recursion, so a deep chain cannot
// exhaust the stack.
func PlacementDetails(err error) (status int, class string, transient, ok bool) {
	if PlacementOf == nil {
		return 0, "", false, false
	}
	pending := []error{err} // nodes still to walk, the next one last
	for len(pending) > 0 {
		node := pending[len(pending)-1]
		pending = pending[:len(pending)-1]
		for node != nil {
			if status, class, transient, ok = PlacementOf(node); ok {
				return status, class, transient, true
			}
			switch u := node.(type) {
			case interface{ Unwrap() error }:
				node = u.Unwrap()
			case interface{ Unwrap() []error }:
				errs := u.Unwrap()
				for i := len(errs) - 1; i >= 0; i-- {
					pending = append(pending, errs[i])
				}
				node = nil
			default:
				node = nil
			}
		}
	}
	return 0, "", false, false
}

// Emitter receives the content of one range in ascending key order.
type Emitter[R, P any] interface {
	// Rows appends rows that sort after everything emitted so far in this
	// range. Ownership of the slice passes to the emitter; the provider must
	// not modify it afterwards. A non-nil error means stop.
	Rows(rows []schema.Row[P]) error
	// Child appends a range whose entire subtree sorts at this position.
	// Ownership of r passes to the emitter even when Child returns an
	// error: the order stage disposes it (Disposer), the provider must not.
	Child(r R) error
}

// Provider produces a tree of ranges. Expand is called concurrently for
// different ranges. It returns an error only when the listing must stop;
// per-entry problems are the provider's to count.
type Provider[R, P any] interface {
	Root() R
	Expand(ctx context.Context, r R, e Emitter[R, P]) error
}

// Disposer is implemented by providers whose ranges hold resources (open
// directory descriptors): the order stage calls Dispose for every range it
// will never expand, when a run is cancelled or fails.
type Disposer[R any] interface {
	Dispose(r R)
}

// Unreader is an Emitter told of each place its range could not read and
// went on past, a listing.Unread with the class of the failure. A provider
// reports each as it meets it, before the Expand that met it returns, and
// may call Unread from several goroutines at once; the Unread's key passes
// to the emitter. A count whose sink is an order.UnreadSink passes them on;
// any other emitter ignores them, and an adapter between a provider and the
// order stage forwards them. A stop is not reported: a walk that stops did
// not finish, and says so.
type Unreader interface {
	Unread(u listing.Unread)
}

// Fencer is an Emitter that accepts coverage fences, the declarations a
// durable spill certifies coverage from (docs/internals/ordering.md,
// "Durable spill"). An emitter that is not one ignores them; an adapter
// between a provider and the order stage forwards both calls.
type Fencer interface {
	// Span declares the range's logical interval (lo, hi] (open: up to ⊤),
	// before its first row: lo is max(request bound, resume key), never a
	// request bound below the resume key. It is also the fence at lo.
	Span(lo, hi string, open bool)
	// Fence declares that every row of the range's logical interval up to
	// x (top: up to ⊤) that the provider will ever emit has been emitted.
	// x is a bound the provider accepts or the run's resume key, never a
	// key below that key.
	Fence(x string, top bool)
}

// Subtreer is an Emitter told which prefix a range owns: every key under
// it that the listing emits, but the prefix itself, is emitted by the range
// or by a range it emits, recursively (a local directory's range and its
// subdirectories'). A provider declares it before the range's first row or
// child. An adapter between a provider and the order stage forwards it.
type Subtreer interface {
	Subtree(prefix string)
}

// Awaiter is an Emitter that tells whether the order stage's drain is at its
// range: the output waits for this range's rows. It is read for the run
// report's account only, never for a decision. An adapter between a
// provider and the order stage forwards it.
type Awaiter interface {
	Awaited() bool
}

// Fencing is a provider whose ranges declare fences through a Fencer
// emitter: durable spill engages only for one (and only when every adapter
// between it and the order stage forwards them).
type Fencing interface {
	Fences() bool
}

// Replaying is a provider whose tree may hold replay ranges: positions the
// order stage fills from a reused coverage certificate (its index) instead
// of expanding the range.
type Replaying[R any] interface {
	Replay(r R) (cert int, ok bool)
}

// Planner is a root made of tiles the order stage takes one at a time, in
// key order, as its window admits them (docs/internals/ordering.md, "The
// frontier window"). The order stage never expands the root itself.
type Planner[R any] interface {
	// Start reads the plan ahead until ctx ends, calling wake (without
	// the caller's locks) whenever Next may answer anew; stop ends the
	// read-ahead and waits for it.
	Start(ctx context.Context, wake func()) (stop func())
	// Next hands out the next tile (ok) if admit accepts its expected
	// rows; it never blocks. With ok false: done at the end of the plan,
	// err on its failure (never a silent end), else nothing is ready yet
	// (wake follows) or admit refused.
	Next(admit func(rows int64) bool) (r R, ok, done bool, err error)
	// Sizes are the plan's sizes the window is set from.
	Sizes() PlanSizes
	// Bound tells the plan that the window binds (it has refused a tile;
	// for the rest of the run): idle workers are then not demand for
	// slicing the tiles admitted.
	Bound(on bool)
}

// PlanSizes are what a plan tells the order stage's window: the prior's
// stored bytes per row (0: unknown) and the window's rows when set (swath
// diag list --seed-from-window-rows; 0: the default target).
type PlanSizes struct {
	RowBytes   float64
	WindowRows int64
}

// Planning is a provider whose root may be a plan: Planner, called before
// Root, returns it (nil: the root is an ordinary range) and makes Root the
// plan's. A caller that never calls it (order.Count) expands the root as
// any range.
type Planning[R any] interface {
	Planner() Planner[R]
}

// Span is a coverage certificate's interval (Lo, Hi] (HiOpen: up to ⊤), as
// a resume hands it to the provider to list around.
type Span struct {
	Lo, Hi string
	HiOpen bool
}

// Reusing is a resumable source that lists around reused certificates:
// Reuse is called before Root, with the certificates' spans in ascending,
// disjoint order; the provider emits a replay range (Replaying) at each one
// and lists only the gaps between them.
type Reusing interface {
	Reuse(spans []Span)
}

// MultiPrefix is a source that can list several disjoint literal prefixes as
// independent root ranges in one run (keyrange.Engine). ResolvePrefixes probes
// the shared prefix once before listing begins; on access_denied it configures
// the source to list prefixes independently. ListedPrefixes returns the
// prefixes it lists independently (non-empty when engaged), or nil when it
// lists a single prefix. EmptyPrefixes returns those of them under which a
// completed run found no key.
type MultiPrefix interface {
	ResolvePrefixes(ctx context.Context, prefixes []string) error
	ListedPrefixes() []string
	EmptyPrefixes() []string
}

// SpanWithinPrefixes reports whether s is a bounded non-⊥ span wholly
// contained inside one prefix in prefixes (sorted, disjoint).
func SpanWithinPrefixes(s Span, prefixes []string) bool {
	if s.HiOpen || s.Lo == "" {
		return false
	}
	for _, pref := range prefixes {
		if strings.HasPrefix(s.Lo, pref) {
			return strings.HasPrefix(s.Hi, pref)
		}
		if pref > s.Lo {
			return false
		}
	}
	return false
}

// UnsafeURL reports whether a URL-valued setting (an endpoint) may carry a
// credential or be reinterpreted downstream: it does not parse, has user
// information, a literal ? or #, or a path whose escapes decode to ?, #, %
// or a control character (an SDK that decodes the path and parses it again
// would see a query or fail on the escape, and quote it in its error).
func UnsafeURL(raw string) bool {
	u, err := url.Parse(raw)
	if err != nil || u.User != nil || strings.ContainsAny(raw, "?#") {
		return true
	}
	// A host that decodes to a space or a control character (an escaped IPv6
	// zone) fails the same second parse.
	return strings.ContainsFunc(u.Path, func(r rune) bool { return r == '?' || r == '#' || r == '%' || r < 0x20 || r == 0x7f }) ||
		strings.ContainsFunc(u.Host, func(r rune) bool { return r <= 0x20 || r == 0x7f })
}

// HTTPURL is raw as an http or https URL with a host; false for any other,
// and for one that UnsafeURL refuses.
func HTTPURL(raw string) (*url.URL, bool) {
	if UnsafeURL(raw) {
		return nil, false
	}
	u, err := url.Parse(raw)
	return u, err == nil && (u.Scheme == "http" || u.Scheme == "https") && u.Hostname() != ""
}

// RedactRoot is root as it may be shown and recorded: SCHEME://[redacted] when
// what is before the first / may be a credential (credentialed), else as given,
// but for the query of a signed URL (SignedQuery): a bucket's key is shown as
// it is. The query of an az:// address is its provider's to redact.
func RedactRoot(root string) string {
	scheme, rest, ok := strings.Cut(root, "://")
	if !ok {
		return root
	}
	if credentialed(strings.ToLower(scheme), rest) {
		return scheme + "://[redacted]"
	}
	if path, _, _ := strings.Cut(root, "?"); strings.EqualFold(scheme, "az") && SignedQuery(path) < 0 {
		return root
	}
	return RedactSigned(root)
}

// credentialed reports whether the authority of SCHEME://rest may be or hold a
// credential: user information, a query or a fragment, percent-encoded or not;
// or a colon, unless a port follows it or it is in an S3 bucket's name: the ARN
// of an access point, or a TENANT:BUCKET that AcceptTenant took, whose key then
// holds no @, as one after a / of a secret would be. A bucket has no port, and
// no escape or control character in its name.
func credentialed(scheme, rest string) bool {
	if scheme != "file" {
		rest = strings.TrimLeft(rest, "/") // s3:///NAME:SECRET@BUCKET
	}
	authority, key, _ := strings.Cut(rest, "/")
	plain := unescape(authority)
	if strings.ContainsAny(plain, "@?#/") {
		return true
	}
	_, port, colon := strings.Cut(plain, ":")
	switch {
	case bucketScheme(scheme):
		if colon && scheme == "s3" {
			_, taken := tenants.Load(authority)
			colon = !s3ARNRe.MatchString(authority) && (!taken || strings.Contains(unescape(key), "@"))
		}
		return colon || strings.Contains(authority, "%") || strings.ContainsFunc(plain, unicode.IsControl)
	case scheme == "bq": // PROJECT may be example.com:logs
		return false
	}
	return colon && !strings.HasPrefix(plain, "[") && !portRe.MatchString(port)
}

// RedactSigned is address without the query of a signed URL (SignedQuery). It
// is for a local path too: a file may be saved under its signed URL's name.
func RedactSigned(address string) string {
	if i := SignedQuery(address); i >= 0 {
		return address[:i] + separator.FindString(address[i:]) + "[redacted]"
	}
	return address
}

// RedactObject is RedactRoot for an address that is no listing's root, such as a
// destination or a report's manifest: what follows a ? or # in the key, where a
// signed URL has its signature, is [redacted] too.
func RedactObject(address string) string {
	shown := RedactRoot(address)
	scheme, _, ok := strings.Cut(shown, "://")
	if i := strings.IndexAny(shown, "?#"); ok && i >= 0 && bucketScheme(scheme) {
		return shown[:i+1] + "[redacted]"
	}
	return shown
}

// bucketScheme reports whether the authority of scheme's addresses is a bucket
// or an account, never a host with a port.
func bucketScheme(scheme string) bool {
	switch strings.ToLower(scheme) {
	case "s3", "gs", "az", "b2", "r2", "t3", "tigris", "vercel":
		return true
	}
	return false
}
