// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package refresh lists one part of a saved listing again and writes the
// result as a new snapshot of that listing: parts that hold the rows
// read, and a complete manifest that names them beside the parts of the
// snapshot it builds on. One call, Prepare, serves every kind of source: a
// directory of a local listing, or a key prefix of an object store's (S3
// and S3-compatible stores, Google Cloud Storage, Azure Blob), each by the
// key rule of its kind. No file of the listing changes; the new snapshot is
// a manifest under the listing's directory, which stays a local directory,
// named by its SHA-256, which reader.OpenDirSnapshot opens and SetCurrent
// can make current for reader.OpenDir. Where the source is read on another
// machine than the one that keeps the listing, ReadPatch there and
// ApplyPatch here make the same snapshot in two halves.
//
// A refresh is a listing of the prefix: the source is listed as swath's
// command lists it, in parallel and in key order, by the engine the
// command would choose for the store (a Cloudflare R2 bucket folder by
// folder, an Azure hierarchical namespace directory by directory), and
// its rows are written as the command writes a listing's parts. So it
// works where a listing of the source does, on Linux, macOS and Windows,
// and a prefix has no size limit: rows past the memory given are spilled
// into the listing's directory, and the parts are cut by size.
//
// A local directory whose entries change during the listing (one removed
// or replaced between the directory's read and the entry's stat) can make
// a refresh incomplete (ErrIncompleteWalk); the caller may simply try
// again.
//
// The API is experimental: it may change in any release.
package refresh

import (
	"context"
	"errors"
	"fmt"
	"slices"
	"strings"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/internal/order"
	storesource "github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/objfile"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

var (
	// ErrIncompleteWalk means the reads do not prove the prefix's whole
	// content: the listing failed, did not reach the end of its scope,
	// could not read an entry or went on past a place it could not read
	// (unless Request.AllowUnread, which records the places it located),
	// or its row counts do not reconcile; a symbolic link's target the
	// saved listing collected could not be read; or, for a local
	// directory, a directory above it is absent, not a directory or could
	// not be reached, or the prefix names something that is no directory.
	// The caller tries again, or refreshes a wider prefix instead.
	ErrIncompleteWalk = errors.New("refresh: the listing does not prove the prefix's content")
	// ErrIncompatibleDataset means the saved listing cannot take a refresh
	// soundly from this source: it is a listing of another kind of source,
	// of another bucket or root, or of versions; its metadata tier or
	// columns are not ones a listing of the source reads here (the names
	// tier of a local listing among them); a filter, an exclusion (but its own output, Prepare) or its
	// scope means a key the refresh does not find need not be gone; or its
	// manifest is one a reader would refuse.
	ErrIncompatibleDataset = errors.New("refresh: the listing cannot take a refresh")
)

// Request names a prefix to list again and the saved listing to put it
// in.
type Request struct {
	// Source is the listing's source: its root as source/local.Open opened
	// it, or its bucket or container as source/s3, source/gcs or
	// source/azblob opened it.
	Source *source.Source
	// DatasetDir is the saved listing's directory.
	DatasetDir string
	// BaseManifestSHA256 names the snapshot to build on, as
	// reader.OpenDirSnapshot takes it: 64 lowercase hex digits.
	BaseManifestSHA256 string
	// Prefix is what to list again. For a local source it is a
	// directory's key below the root, ending in "/": "a/b/". For an object
	// store it is any non-empty key prefix, UTF-8: "logs/2026-11", or
	// "logs/" for a folder; it need not end at a "/". An Azure account
	// with a hierarchical namespace lists directories: its prefix ends in
	// "/". One with the query of a signed URL ("a?X-Amz-Signature=…") is
	// refused, since the manifest records the prefix.
	Prefix []byte
	// Workers is the listing's concurrency; 0 is the source's default.
	Workers int
	// SortBuffer bounds the bytes of rows held in memory while they are
	// put in key order and written, as a listing's --sort-buffer does
	// (command.ListOptions.SortBuffer); rows past it are spilled into
	// DatasetDir, beside the parts being written. 0 is 128 MiB.
	SortBuffer int64
	// AllowUnread writes a listing that went on past places it could not
	// read as a partial refresh, instead of refusing it with
	// ErrIncompleteWalk: the walked range records each place's key and
	// reason in the manifest (reader.RefreshedRange.Unread), or, past
	// 1,000 places or the manifest's budget for them, their count alone
	// (UnreadTruncated), and the manifest is of
	// reader.PartialMetadataVersion. A directory on another device than
	// the root's (a nested mount), which the listing lists and does not
	// enter, is recorded the same way with reason
	// reader.UnreadOtherDevice: not unreadable, but nothing under it is
	// proven. Emit and Result.Summary see it as an Unread whose Reason
	// matches listing.ErrOtherDevice. The listing must still reach the end
	// of the prefix and hand on the key of every entry it counts as
	// unreadable; a symbolic link's target it could not read, and a
	// directory above the prefix it could not read, are refused as without
	// it.
	AllowUnread bool
	// AllowOtherDevice (experimental) saves a read whose only shortfall is
	// directories on another device than the root's (nested mounts), which
	// the listing lists and does not enter: each is recorded as with
	// AllowUnread (reason reader.UnreadOtherDevice; manifest of
	// reader.PartialMetadataVersion), and nothing under it is proven. Any
	// place the listing could not read refuses the read, with
	// ErrIncompleteWalk before anything is installed, as with neither
	// option. With AllowUnread it changes nothing.
	AllowOtherDevice bool
	// Emit, which may be nil, receives the entries read, in batches, and
	// each place the listing could not read in a batch of its own,
	// serially (never two calls at once), from the goroutine that called
	// Prepare, but for places past a bound of 1,024 that the listing met
	// with no entries between, which come from the listing's worker that
	// met the last of them. A batch is borrowed and valid only during the
	// call. An error it returns stops the preparation, and is returned; a
	// panic in it does the same, returned as an error that says what it
	// panicked with.
	Emit func(listing.WalkBatch) error
}

// Result is a snapshot Prepare or ApplyPatch wrote, or the read ReadPatch
// made for one.
type Result struct {
	// ManifestSHA256 names the new snapshot: the SHA-256 of its manifest's
	// bytes, which reader.OpenDirSnapshot takes.
	ManifestSHA256 string
	// PublishedAt is the manifest's extensions.swath.published_at, exactly
	// as written: UTC, in microseconds.
	PublishedAt time.Time
	// Summary counts what Emit was handed, over the window of the whole
	// read. On failure it is the read's so far, when the read began.
	Summary listing.WalkSummary
	// Absent reports that nothing is at the prefix, which the new snapshot
	// then holds no key of: a local directory proven absent, or an object
	// store's prefix that no key begins with. The rows restated above a
	// local directory are kept.
	Absent bool
	// Replaced are the key ranges this call replaced, in key order, each
	// with the window of the read that restated it and, with AllowUnread,
	// the places it could not read, as the manifest records them. The
	// manifest's extensions.swath.refreshed_ranges holds these and what
	// earlier refreshes left.
	Replaced []reader.RefreshedRange
	// LeftOut are the listing's own output directories under the prefix
	// (coverage.own_output_exclusions), by key, which the read left out as
	// the listing did: neither read nor restated, nor handed to Emit. With
	// any, Summary is not Complete and its Evidence.Unlocated is nil, since
	// keys under them were not read, and CompleteButLeftOut reports
	// whether the read read every other entry under the prefix, as
	// Summary.Complete would have without them. Experimental.
	LeftOut            []string
	CompleteButLeftOut bool
}

// Prepare lists req.Prefix of req.Source once and writes parts and a
// complete manifest into req.DatasetDir: a snapshot of the listing at
// req.BaseManifestSHA256 in which the rows read replace the listing's in
// the key ranges the prefix names, by the key rule of the listing's kind.
// For an object store the ranges are every key that begins with the
// prefix; for a local root, the directory's own key and everything under
// it, and the keys of each directory above it, which Prepare restates.
// docs/go/refresh-rules.md compares the two rules and lists what each refuses.
//
// The source is listed as the command lists it, at the saved listing's
// metadata tier and with its optional columns, and the rows are written
// as a listing's parts are, cut by size (package refresh's documentation).
//
// The new snapshot is not current until the caller calls SetCurrent or
// records Result.ManifestSHA256; Prepare changes no file the listing had,
// and the caller removes nothing in req.DatasetDir (Prune does). Each
// replaced key range is recorded in extensions.swath.refreshed_ranges with
// the window of the read that restated it, and returned in Result.Replaced.
//
// A listing that does not prove the prefix's whole content, or a
// directory above a local prefix that cannot be read, is
// ErrIncompleteWalk; with req.AllowUnread, one that proves all but the
// places it could not read and located is written, as a partial range. A saved listing in which a key the refresh did not
// find need not be gone, or whose rows a listing of the source does not
// reproduce (another source or bucket, versions, a filter, an exclusion,
// a scope, a tier or column the source does not read, a manifest a reader
// would refuse), is ErrIncompatibleDataset. The listing's own output
// directory (own_output_exclusions) is the exception: a prefix that holds
// it is read without it, as the listing was, and the walked range is
// recorded as the ranges around its keys, which stay unproven and keep
// any rows the snapshot had there; a row the read hands on there is
// ErrIncompleteWalk; a prefix at or under it is ErrIncompatibleDataset.
// A malformed request is
// listing.ErrInvalidRequest, and a source no listing lists is
// listing.ErrUnsupported. An error Emit returns stops the call and is
// returned.
//
// Each part and the manifest are named by the SHA-256 of their bytes,
// created if absent and never replaced, and durable on return: each is
// synced and linked under its name, its directory and the dataset
// directory synced, the parts before the manifest, all through
// req.DatasetDir opened once, never following a symbolic link or a
// junction; its filesystem must have hard links (NTFS has). Concurrent
// calls on one listing may share a part. A failed call removes its own
// temporary files and its spill, and names no part in a manifest; a crash
// can leave some, which Prune removes. A dataset directory renamed while
// a call lists fails the call: nothing is written to what took its name.
func Prepare(ctx context.Context, req Request) (Result, error) {
	if err := req.check(); err != nil {
		return Result{}, err
	}
	lister, err := listerOf(req.Source)
	if err != nil {
		return Result{}, err
	}

	dir, err := dataset.OpenDir(req.DatasetDir)
	if err != nil {
		return Result{}, fmt.Errorf("refresh: the dataset directory: %w", err)
	}
	defer dir.Close()
	base, err := reader.OpenSnapshot(ctx, dir.Source(), req.BaseManifestSHA256, seekparquet.OpenOptions{})
	if err != nil {
		return Result{}, fmt.Errorf("refresh: the base snapshot: %w", err)
	}
	defer base.Close()

	// The first half (readPatch, which ReadPatch runs where the source
	// is) writes the parts straight into the listing's directory; the
	// second (applyPatch, which ApplyPatch runs where the listing is)
	// names them in the new snapshot.
	p, err := readPatch(ctx, req.listingRequest(), lister, base.Metadata(), dir, req.DatasetDir)
	res := p.result()
	if err != nil {
		return res, err
	}
	return applyPatch(ctx, dir, base, p, res)
}

// listerOf is the source's lister of a prefix: every source a listing
// lists has one, and any other is listing.ErrUnsupported.
func listerOf(src *source.Source) (live.Lister, error) {
	lister, ok := (*live.Source)(src).Store().(live.Lister)
	if !ok {
		return nil, fmt.Errorf("%w: a refresh of this kind of source", listing.ErrUnsupported)
	}
	return lister, nil
}

// listingRequest is what a read of a prefix takes of a request, whether
// Prepare's or ReadPatch's.
type listingRequest struct {
	prefix           []byte
	workers          int
	sortBuffer       int64
	allowUnread      bool
	allowOtherDevice bool
	emit             func(listing.WalkBatch) error
}

// listingRequest is what req asks of its read.
func (req *Request) listingRequest() listingRequest {
	return listingRequest{prefix: req.Prefix, workers: req.Workers, sortBuffer: req.SortBuffer, allowUnread: req.AllowUnread, allowOtherDevice: req.AllowOtherDevice, emit: req.Emit}
}

// patch is the first half of a refresh, as its second takes it: the key
// ranges the read replaces, by the listing's key rule, each dated and
// with the places its read could not read, in the order and the pieces
// the new snapshot records them (leaveOut, datedRange.recorded), and the
// parts of the rows read, installed in key order; and what the call
// returns of the read.
type patch struct {
	rule   keyRule
	ranges []reader.RefreshedRange
	reps   []seekparquet.Replacement

	// install, when not nil, installs parts staged but not yet installed,
	// once the manifest of the new snapshot, m as bytes, names them,
	// refusing them as it checks them (ApplyPatch); nil when the read
	// installed its own.
	install func(ctx context.Context, m seekparquet.Manifest, manifest []byte) error

	summary        listing.WalkSummary
	absent         bool
	own            []string
	completeButOwn bool
}

// result is what a call returns of p before the new snapshot is written.
func (p patch) result() Result {
	return Result{Summary: p.summary, Absent: p.absent, LeftOut: slices.Clone(p.own), CompleteButLeftOut: p.completeButOwn}
}

// readPatch lists lr's prefix of the source through lister, admitted
// against m, the metadata of the snapshot to build on, and installs the
// parts of the rows read in dir, opened at path, under patches/ (staging:
// its temporary files and spill there, removed when it returns). On
// failure the patch holds what the read returns so far (patch.result).
func readPatch(ctx context.Context, lr listingRequest, lister live.Lister, m reader.Metadata, dir *dataset.Dir, path string) (patch, error) {
	r, ranges, err := admit(ctx, lr, lister, m)
	if err != nil {
		return patch{}, err
	}
	r.st = newStaging(dir, path)
	defer r.st.remove()

	got, err := r.run(ctx)
	p := patch{rule: r.rule, summary: got.summary, absent: got.absent, own: r.own, completeButOwn: got.completeButOwn}
	if err != nil {
		return p, err
	}
	dated, err := dateRanges(ranges, got.windows)
	if err != nil {
		return p, err
	}
	dated[len(dated)-1].gaps = got.gaps // the walked range, last (keyRule.replaced)
	for _, d := range append(dated[:len(dated)-1], leaveOut(dated[len(dated)-1], r.own, r.rule == entryKeys)...) {
		p.ranges = append(p.ranges, d.recorded())
	}
	p.reps = make([]seekparquet.Replacement, len(got.parts))
	for i, part := range got.parts {
		if p.reps[i], err = r.st.install(part.tmp, part.SHA256); err != nil {
			return p, err
		}
	}
	return p, nil
}

// applyPatch writes the snapshot of base in which p's parts, installed in
// dir (patch.install installs those staged first), replace the rows of
// p's ranges, and returns res with its digest, publication time and the
// ranges it replaced.
func applyPatch(ctx context.Context, dir *dataset.Dir, base *reader.Dataset, p patch, res Result) (Result, error) {
	publishedAt := time.Now().UTC().Truncate(time.Microsecond)
	m, manifest, replaced, err := newVersion(ctx, base, p.reps, p.ranges, p.rule, publishedAt)
	if err != nil {
		return res, err
	}
	if p.install != nil {
		if err := p.install(ctx, m, manifest); err != nil {
			return res, err
		}
	}
	if res.ManifestSHA256, err = writeManifest(ctx, dir, manifest); err != nil {
		return res, err
	}
	res.PublishedAt, res.Replaced = publishedAt, replaced
	return res, nil
}

// admit refuses a request the saved listing (m) cannot take, before
// anything is listed, and returns the read of its prefix and the key
// ranges the read replaces. The prefix must be one the listing's key rule
// and scope admit (admitPrefix), the source's lister must open a listing
// of it as the saved one was listed (live.ErrNotAsListed, which is
// ErrIncompatibleDataset), and the listing's filters and exclusions must
// leave the ranges whole for the filters that listing applies
// (admitRanges).
func admit(ctx context.Context, lr listingRequest, lister live.Lister, m reader.Metadata) (*reading, []keyRange, error) {
	prefix := string(lr.prefix)
	rule, err := admitPrefix(m, prefix)
	if err != nil {
		return nil, nil, err
	}

	l, err := lister.OpenListing(ctx, prefix, lr.workers, m)
	switch {
	case ctx.Err() != nil:
		return nil, nil, ctx.Err()
	case errors.Is(err, live.ErrNotAsListed):
		return nil, nil, fmt.Errorf("%w: %w", ErrIncompatibleDataset, err)
	case err != nil:
		return nil, nil, objfile.RedactError(err)
	}
	ranges, own, err := admitRanges(m, rule, prefix, l.Report().Coverage.Filters)
	if err != nil {
		return nil, nil, err
	}

	budget := lr.sortBuffer
	if budget == 0 {
		budget = order.DefaultBudget
	}
	var columns []string
	if m.Collected != nil {
		columns = m.Collected.Columns
	}
	return &reading{l: l, rule: rule, prefix: prefix, own: own, budget: budget, allowUnread: lr.allowUnread, allowOtherDevice: lr.allowOtherDevice,
		emitter: emitter{emit: lr.emit, local: rule == entryKeys, prefix: prefix, record: lr.allowUnread || lr.allowOtherDevice}, links: linksOf(l.Schema(), columns)}, ranges, nil
}

// admitPrefix is the key rule of the saved listing whose metadata is m,
// for a read of prefix: the prefix must have the form of the rule
// (listing.ErrInvalidRequest), and the listing's scope must hold it
// (ErrIncompatibleDataset). One with the query of a signed URL is refused too,
// as the manifest would record its signature: refresh a prefix above it.
func admitPrefix(m reader.Metadata, prefix string) (keyRule, error) {
	if storesource.SignedQuery(prefix) >= 0 {
		return 0, fmt.Errorf("%w: prefix %q has a signed URL's query, which a manifest would record: refresh a prefix above it", listing.ErrInvalidRequest, storesource.RedactSigned(prefix))
	}
	rule, err := ruleOf(m.SchemaID)
	if err != nil {
		return 0, err
	}
	if err := rule.checkPrefix(prefix); err != nil {
		return 0, err
	}
	if err := rule.admitScope(m.Scope, prefix); err != nil {
		return 0, err
	}
	return rule, nil
}

// admitRanges are the key ranges a read of prefix replaces in the saved
// listing whose metadata is m, by its rule, and the listing's own output
// directories the read leaves out, for a read whose listing applies the
// filters applied: refused, as ErrIncompatibleDataset, when the listing's
// filters and exclusions do not leave the ranges whole (admitCoverage) or
// its refreshed ranges hold keys of its own output (admitOwnEvidence).
func admitRanges(m reader.Metadata, rule keyRule, prefix string, applied []reader.Filter) ([]keyRange, []string, error) {
	ranges := rule.replaced(prefix)
	own, err := admitCoverage(m.Coverage, applied, ranges, prefix)
	if err != nil {
		return nil, nil, err
	}
	if err := admitOwnEvidence(m); err != nil {
		return nil, nil, err
	}
	return ranges, own, nil
}

// check refuses a malformed request with listing.ErrInvalidRequest, before
// its prefix is read by its listing's key rule.
func (r *Request) check() error {
	switch {
	case r.Source == nil:
		return fmt.Errorf("%w: no source", listing.ErrInvalidRequest)
	case r.DatasetDir == "":
		return fmt.Errorf("%w: no dataset directory", listing.ErrInvalidRequest)
	case !isDigest(r.BaseManifestSHA256):
		return fmt.Errorf("%w: the base snapshot is named by 64 lowercase hex digits", listing.ErrInvalidRequest)
	}
	return r.listingRequest().check()
}

// check refuses, with listing.ErrInvalidRequest, an empty prefix, one
// that holds a NUL byte, and a negative Workers or SortBuffer.
func (lr listingRequest) check() error {
	switch {
	case len(lr.prefix) == 0:
		return fmt.Errorf("%w: the prefix is empty", listing.ErrInvalidRequest)
	case strings.IndexByte(string(lr.prefix), 0) >= 0:
		return fmt.Errorf("%w: the prefix holds a NUL byte", listing.ErrInvalidRequest)
	case lr.workers < 0 || lr.sortBuffer < 0:
		return fmt.Errorf("%w: a negative Workers or SortBuffer", listing.ErrInvalidRequest)
	}
	return nil
}
