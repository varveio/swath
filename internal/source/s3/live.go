// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package s3

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"net/http"
	"net/url"
	"strconv"
	"strings"
	"time"

	"github.com/varveio/swath/internal/bind"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/keyrange"
	"github.com/varveio/swath/internal/source/objhttp"
	"github.com/varveio/swath/internal/source/s3/client"
	"github.com/varveio/swath/internal/source/tree"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// maxListKeys is the most keys one ListObjectsV2 answer holds.
const maxListKeys = 1000

// Live is a bucket opened for one-level listings, lookups and walks
// (OpenLive): the built client, with its credentials and admission, and
// no listing, which each walk opens for itself (Walk). It is a
// live.Store, safe for concurrent use.
type Live struct {
	bucket   string
	client   *client.Client
	location string
	// r2: the store does not list keys in byte order (Options.r2: a
	// Cloudflare R2 endpoint, or Compat CompatR2), so List sorts what it
	// serves (listSorted).
	r2 bool
	// b2: the store is Backblaze B2 (Options.b2), so List continues past
	// keys whose continuation token it refuses (b2ListFolder).
	b2 bool
	// opt is what the bucket was opened with: what decides how a listing
	// of it is opened (OpenListing, Walk).
	opt Options
}

var _ live.Store = (*Live)(nil)

// OpenLive builds opt.Bucket's client as New does, which may load
// credentials, and lists nothing. It does not use opt.Prefix, the range
// engine's policy or a supplied Client. Its errors match a class of
// package listing (objhttp.ListingClass), or are ctx's own.
func OpenLive(ctx context.Context, opt Options) (*Live, error) {
	opt.Client = nil
	p, _, err := connect[Object](ctx, opt)
	if err != nil {
		return nil, failure(ctx, err)
	}
	r2 := opt.r2()
	loc := location(opt, p.region)
	if r2 {
		// A sorted level's page tokens are not the store's (levelCursor):
		// a token of one is not taken by the other.
		loc += "\x00sorted"
	}
	return &Live{bucket: opt.Bucket, client: p.client.(*client.Client), location: loc, r2: r2, b2: b2Restarts(p.b2, opt.endpoint()), opt: opt}, nil
}

// OpenListing opens the lister's listing of the bucket's current objects
// under prefix (live.Lister): Open's, by key ranges or folder by folder
// as the options the bucket was opened with choose (a Cloudflare R2
// bucket's folder by folder), over the source's client, with the columns
// the saved listing collected. A page whose client retries are exhausted
// fails the listing.
func (l *Live) OpenListing(ctx context.Context, prefix string, workers int, as reader.Metadata) (bind.Listing, error) {
	columns, err := live.ObjectsOf(as, Schema.ID, "s3", "s3://"+l.bucket, l.bucket)
	if err != nil {
		return nil, err
	}
	opt := l.opt
	if err := source.Collect(columns, opt.columns()...); err != nil {
		return nil, fmt.Errorf("%w: %w", live.ErrNotAsListed, err)
	}
	if workers == 0 {
		workers = walkWorkers
	}
	opt.Client, opt.Workers, opt.NeedSize, opt.Policy = l.client, workers, true, keyrange.Policy{FailExhausted: true}

	o, err := Open(ctx, "s3://"+l.bucket+"/"+prefix, opt)
	if err != nil {
		return nil, failure(ctx, err)
	}
	return bind.Erase(o.Bound(), bind.Typed[Object]{Entries: entries, Report: o.Report, Workers: workers}), nil
}

var _ live.Lister = (*Live)(nil)

// location names the bucket the client reaches by what decides which
// bucket of a name that is, as Identity does: the bucket, the endpoint in
// its canonical form, the resolved signing region and the addressing
// flags.
func location(opt Options, region string) string {
	return strings.Join([]string{"s3", opt.Bucket, endpointCanonical(opt.Endpoint, opt.PathStyle), region,
		strconv.FormatBool(opt.PathStyle), strconv.FormatBool(opt.FIPS), strconv.FormatBool(opt.DualStack)}, "\x00")
}

// Location identifies the bucket (live.Store).
func (l *Live) Location() string { return l.location }

// List is one ListObjectsV2 with the delimiter "/", the client's retries
// included (live.Store). A continuation token that is the page's last key
// as XML text is set back to the key (textToken), as in a run; a library
// page has no run report, so nothing counts it (token_check.repaired
// counts it in a run). On a store that does not list keys in byte order
// (r2) a level is served sorted, or refused (listSorted).
func (l *Live) List(ctx context.Context, prefix []byte, token string, max int) (*live.Level, error) {
	if l.r2 {
		return l.listSorted(ctx, prefix, token, max)
	}
	in := client.ListInput{Bucket: l.bucket, Prefix: string(prefix), Delimiter: "/", ContinuationToken: token, MaxKeys: min(max, maxListKeys)}
	var out *client.Page
	var err error
	if l.b2 {
		out, _, err = b2ListFolder(ctx, l.client, in, true)
	} else if out, err = l.client.ListObjectsV2(ctx, &in); err == nil {
		textToken(out) // the key a text token stands for (tokencheck.go)
	}
	if err != nil {
		return nil, failure(ctx, err)
	}

	lvl := &live.Level{
		Objects:   make([]listing.Entry, len(out.Contents)),
		Prefixes:  make([][]byte, len(out.CommonPrefixes)),
		Truncated: out.IsTruncated,
		Next:      out.NextContinuationToken,
	}
	for i := range out.Contents {
		lvl.Objects[i] = listed(&out.Contents[i])
	}
	for i, p := range out.CommonPrefixes {
		lvl.Prefixes[i] = []byte(p)
	}
	return lvl, nil
}

// listed is a listed object's entry, with no size when the store sent
// none.
func listed(o *client.Object) listing.Entry {
	e := listing.Entry{Key: []byte(o.Key), Kind: listing.KindObject}
	if !o.NoSize {
		size := o.Size
		e.Size = &size
	}
	if o.Mtime != 0 {
		t := time.UnixMicro(o.Mtime).UTC()
		e.LastModified = &t
	}
	if o.StorageClass != "" {
		class := o.StorageClass
		e.StorageClass = &class
	}
	return e
}

// RequestURL resolves the opened bucket's request destination without I/O.
func (l *Live) RequestURL(ctx context.Context) (*url.URL, error) {
	return l.client.RequestURL(ctx, l.bucket)
}

// Placement reads the region reported by HeadBucket, which uses the same
// s3:ListBucket permission as listing a general purpose bucket.
func (l *Live) Placement(ctx context.Context) (live.Description, error) {
	region, err := l.client.HeadBucketRegion(ctx, l.bucket)
	if err == nil {
		return live.Description{Location: region}, nil
	}

	var response *client.Error
	if errors.As(err, &response) {
		switch response.Status {
		case http.StatusMethodNotAllowed, http.StatusNotImplemented:
			return live.Description{}, nil
		}
	}
	return live.Description{}, objhttp.PlacementError(err, "S3")
}

// Lookup is HeadObject of key (live.Store): present with what the answer
// says of the object. S3 answers a missing key and a missing bucket with
// the same 404, so a 404 is absent only once HeadBucket shows the bucket
// is there; a missing bucket and a failed probe leave the key unknown. Any
// other failure leaves it unknown too, with its class: a 403 is ErrAuth,
// since S3 answers a missing key so to credentials that may not list.
func (l *Live) Lookup(ctx context.Context, key []byte) (listing.LookupResult, error) {
	h, err := l.client.HeadObject(ctx, l.bucket, string(key))
	switch {
	case err == nil:
		return listing.LookupResult{State: listing.LookupPresent, Entry: headed(key, h)}, nil
	case ctx.Err() != nil:
		return listing.LookupResult{}, ctx.Err()
	case !notFound(err):
		return unknown(classed(err)), nil
	}

	err = l.client.HeadBucket(ctx, l.bucket)
	switch {
	case err == nil:
		return listing.LookupResult{State: listing.LookupAbsent}, nil
	case ctx.Err() != nil:
		return listing.LookupResult{}, ctx.Err()
	case notFound(err):
		return unknown(fmt.Errorf("%w: bucket %q: %w", listing.ErrNotFound, l.bucket, err)), nil
	}
	return unknown(classed(err)), nil
}

// headed is the entry a HeadObject answer describes. S3 names the storage
// class in every answer but one of class STANDARD.
func headed(key []byte, h *client.Head) *listing.Entry {
	class := h.StorageClass
	if class == "" {
		class = "STANDARD"
	}
	return &listing.Entry{Key: bytes.Clone(key), Kind: listing.KindObject, Size: h.Size, LastModified: h.LastModified, StorageClass: &class}
}

// notFound: S3 answered 404. A HEAD answer has no body to name a code.
func notFound(err error) bool {
	var e *client.Error
	return errors.As(err, &e) && e.Status == http.StatusNotFound
}

func unknown(reason error) listing.LookupResult {
	return listing.LookupResult{State: listing.LookupUnknown, Reason: reason}
}

// failure is a failed call's error: ctx's own once it has ended, else err
// in its class.
func failure(ctx context.Context, err error) error {
	if ctx.Err() != nil {
		return ctx.Err()
	}
	return classed(err)
}

// classed is err in its class (objhttp.Classed), told as a library caller
// reads it (library). A folder the folder walk would hold more of than its
// bounds allow (tree.FolderLimitError) is listing.ErrUnsupported: the
// store holds a folder this source cannot list whole, and asking again
// lists the same folder; it is not a store that failed to answer
// (ErrUnavailable, which objhttp.Classed would read it as).
func classed(err error) error {
	if le := (*tree.FolderLimitError)(nil); errors.As(err, &le) {
		return fmt.Errorf("%w: %w", listing.ErrUnsupported, err)
	}
	return objhttp.Classed(library(err))
}

// library is err with the message a library caller reads: a wrong-region
// answer names the bucket's region but not the command's flag, which a
// library caller does not have (it sets s3.Options.Region). The answer
// stays in the chain, for errors.As and the classes.
func library(err error) error {
	var e *client.Error
	if !errors.As(err, &e) || e.Region == "" {
		return err
	}
	return libraryError{err: err, msg: strings.Replace(err.Error(), e.Error(), e.Library(), 1)}
}

type libraryError struct {
	err error
	msg string
}

func (e libraryError) Error() string { return e.msg }
func (e libraryError) Unwrap() error { return e.err }

// Close closes the client's idle connections (live.Store).
func (l *Live) Close() error {
	l.client.CloseIdleConnections()
	return nil
}
