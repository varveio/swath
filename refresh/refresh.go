// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package refresh lists one part of a saved listing again and writes the
// result as a new version of that listing: a part that holds the rows
// read, and a complete manifest that names it beside the parts of the
// version it builds on. One call, Prepare, serves every kind of source: a
// directory of a local listing, or a key prefix of an object store's (S3
// and S3-compatible stores, Google Cloud Storage, Azure Blob), each by the
// key rule of its kind. No file of the listing changes; the new version is
// a manifest under the listing's directory, which stays a local directory,
// named by its SHA-256, which reader.OpenDirVersion opens.
//
// Prepare and Prune run on Linux, macOS and Windows. On Windows a local
// source takes no refresh yet (listing.ErrUnsupported); a bucket does. A
// version they wrote opens with reader.OpenDirVersion on every platform.
//
// A local directory whose entries change during the walk (one renamed or
// replaced between the directory's read and the entry's stat) can make a
// refresh incomplete (ErrIncompleteWalk); the caller may simply try again.
//
// The API is experimental: it may change in any release.
package refresh

import (
	"context"
	"fmt"
	"strings"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/live"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

var (
	// ErrIncompleteWalk means the reads do not prove the prefix's whole
	// content: the walk failed, did not finish, handed on an Unread, left
	// rows unlocated or, for a local directory, lacks the directory's own
	// row; a symbolic link's target the listing collected could not be
	// read; or a directory above a local one is absent, not a directory or
	// could not be reached. The caller refreshes a wider prefix instead.
	ErrIncompleteWalk = live.ErrRefreshIncomplete
	// ErrRowBudgetExceeded means the rows exceeded Request.MaxRowBytes.
	ErrRowBudgetExceeded = live.ErrRefreshBudget
	// ErrIncompatibleDataset means the listing cannot take a refresh
	// soundly from this source: it is a listing of another kind of source,
	// of another bucket or root, or of versions; its metadata tier or
	// columns are not ones a live walk here reads as the listing did; a
	// filter, an exclusion or its scope means a key the walk does not find
	// need not be gone; or the source cannot be walked as the listing was
	// (a Cloudflare R2 bucket, an Azure hierarchical namespace).
	ErrIncompatibleDataset = live.ErrRefreshIncompatible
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
	// BaseManifestSHA256 names the version to build on, as
	// reader.OpenDirVersion takes it: 64 lowercase hex digits.
	BaseManifestSHA256 string
	// Prefix is what to list again. For a local source it is a
	// directory's key below the root, ending in "/": "a/b/". For an object
	// store it is any non-empty key prefix, UTF-8: "logs/2026-11", or
	// "logs/" for a folder; it need not end at a "/".
	Prefix []byte
	// Workers is the walk's concurrency; 0 is the source's default.
	Workers int
	// MaxRowBytes bounds the rows held in memory until they are written,
	// each row charged 128 bytes plus its key and its strings (a local
	// row's link target, an object's ETag, storage class and the like).
	// It must be positive. It does not bound the walk's own memory or the
	// writer's.
	MaxRowBytes int64
	// Emit, which may be nil, receives every batch of the walk, serially;
	// a batch is borrowed and valid only during the call. An error it
	// returns stops the walk and the preparation, and is returned.
	Emit func(listing.WalkBatch) error
}

// Result is a version Prepare wrote.
type Result struct {
	// ManifestSHA256 names the new version: the SHA-256 of its manifest's
	// bytes, which reader.OpenDirVersion takes.
	ManifestSHA256 string
	// PublishedAt is the manifest's extensions.swath.published_at, exactly
	// as written: UTC, in microseconds.
	PublishedAt time.Time
	// Summary is the walk's summary, its acquisition window included. On
	// failure it is the walk's when the walk ran.
	Summary listing.WalkSummary
	// Absent reports that the walk found nothing at the prefix, which the
	// new version then holds no key of: a local directory proven absent,
	// or an object store's prefix that no key begins with. The rows
	// restated above a local directory are kept.
	Absent bool
}

// Prepare lists req.Prefix of req.Source once and writes a part and a
// complete manifest into req.DatasetDir: a version of the listing at
// req.BaseManifestSHA256 in which the rows read replace the listing's in
// the key ranges the prefix names, by the key rule of the source's kind.
// For an object store the ranges are every key that begins with the
// prefix; for a local root, the directory's own key and everything under
// it, and the keys of each directory above it, which Prepare restates.
// docs/library.md compares the two rules and lists what each refuses.
//
// The new version is not current until the caller records
// Result.ManifestSHA256; Prepare changes no file the listing had, and the
// caller removes nothing in req.DatasetDir (Prune does). Each replaced key
// range is recorded in extensions.swath.refreshed_ranges with the window
// of the read that restated it.
//
// A walk that does not prove the prefix's whole content, or a directory
// above a local prefix that the walk's descent does not prove, is
// ErrIncompleteWalk. A listing in which a key the walk did not find need
// not be gone, or whose rows the walk does not reproduce (another source
// or bucket, versions, a filter, an exclusion, a scope, a tier or column a
// walk does not read, a manifest a reader would refuse), is
// ErrIncompatibleDataset. Rows, and the replaced key ranges, beyond
// req.MaxRowBytes are ErrRowBudgetExceeded, the ranges checked before
// anything is read. A malformed request is listing.ErrInvalidRequest; a
// source no refresh lists (a local one on Windows included) and a local
// prefix longer than a listing keeps a key are listing.ErrUnsupported. An
// error Emit returns stops the call and is returned.
//
// The part and the manifest are named by the SHA-256 of their bytes,
// created if absent and never replaced, and durable on return: each is
// synced and linked under its name, its directory and the dataset
// directory synced, the part before the manifest, all through
// req.DatasetDir opened once, never following a symbolic link or a
// junction; its filesystem must have hard links (NTFS has).
// Concurrent calls on one listing may share a part. A failed call removes
// only its own temporary files; a crash can leave some, which Prune
// removes.
func Prepare(ctx context.Context, req Request) (Result, error) {
	if err := req.check(); err != nil {
		return Result{}, err
	}
	k, err := kindOf(req.Source)
	if err != nil {
		return Result{}, err
	}
	prefix := string(req.Prefix)
	ranges, held, err := k.Replaced(prefix, req.MaxRowBytes)
	if err != nil {
		return Result{}, err
	}

	dir, err := dataset.OpenDir(req.DatasetDir)
	if err != nil {
		return Result{}, fmt.Errorf("refresh: the dataset directory: %w", err)
	}
	defer dir.Close()
	base, err := reader.OpenVersion(ctx, dir.Source(), req.BaseManifestSHA256, seekparquet.OpenOptions{})
	if err != nil {
		return Result{}, fmt.Errorf("refresh: the base version: %w", err)
	}
	defer base.Close()

	meta := base.Metadata()
	if err := admitCoverage(meta.Coverage, k.Filtered, ranges); err != nil {
		return Result{}, err
	}
	var emitErr error
	emit := func(b listing.WalkBatch) error {
		if req.Emit != nil {
			emitErr = req.Emit(b)
		}
		return emitErr
	}
	read, err := k.Read(ctx, meta, prefix, req.MaxRowBytes-held, req.Workers, emit)
	res := Result{Summary: read.Summary, Absent: read.Absent}
	switch {
	case emitErr != nil:
		return res, emitErr
	case err != nil:
		return res, err
	}

	rep, err := writePart(ctx, dir, read.Schema, read.Rows)
	if err != nil {
		return res, err
	}
	publishedAt := time.Now().UTC().Truncate(time.Microsecond)
	dated, err := dateRanges(ranges, read.Windows)
	if err != nil {
		return res, err
	}
	manifest, err := newVersion(ctx, base, rep, dated, publishedAt)
	if err != nil {
		return res, err
	}
	if res.ManifestSHA256, err = writeManifest(ctx, dir, manifest); err != nil {
		return res, err
	}
	res.PublishedAt = publishedAt
	return res, nil
}

// kindOf is how src's store takes a refresh (live.Refreshable): each
// kind of store says so in its own package, so this package knows no
// provider. A store without it is listing.ErrUnsupported.
func kindOf(src *source.Source) (live.RefreshKind, error) {
	r, ok := (*live.Source)(src).Store().(live.Refreshable)
	if !ok {
		return nil, fmt.Errorf("%w: a refresh of this kind of source", listing.ErrUnsupported)
	}
	return r.RefreshKind(), nil
}

// check refuses a malformed request with listing.ErrInvalidRequest, before
// its prefix is read by its kind's rule.
func (r *Request) check() error {
	switch {
	case r.Source == nil:
		return fmt.Errorf("%w: no source", listing.ErrInvalidRequest)
	case r.DatasetDir == "":
		return fmt.Errorf("%w: no dataset directory", listing.ErrInvalidRequest)
	case len(r.BaseManifestSHA256) != 64 || strings.Trim(r.BaseManifestSHA256, "0123456789abcdef") != "":
		return fmt.Errorf("%w: the base version is named by 64 lowercase hex digits", listing.ErrInvalidRequest)
	case len(r.Prefix) == 0:
		return fmt.Errorf("%w: the prefix is empty", listing.ErrInvalidRequest)
	case r.MaxRowBytes <= 0:
		return fmt.Errorf("%w: MaxRowBytes must be positive", listing.ErrInvalidRequest)
	}
	return nil
}

// dateRanges is ranges, the kind's replaced ranges, each with windows[i],
// the window of the read that restated it. A window whose end
// precedes its start on the wall clock, which a clock stepped back during
// the read gives (the monotonic clock hides it from time.Time's
// comparisons, and a manifest keeps wall times only), dates nothing: it is
// ErrIncompleteWalk.
func dateRanges(ranges []live.KeyRange, windows []live.Window) ([]datedRange, error) {
	if len(windows) != len(ranges) {
		return nil, fmt.Errorf("refresh: %d windows for %d ranges", len(windows), len(ranges))
	}
	out := make([]datedRange, len(ranges))
	for i, kr := range ranges {
		w := windows[i]
		if w.Finished.Round(0).Before(w.Started.Round(0)) {
			return nil, fmt.Errorf("%w: the wall clock went back during the read (%v to %v)", ErrIncompleteWalk, w.Started.Round(0), w.Finished.Round(0))
		}
		out[i] = datedRange{KeyRange: kr, Window: w}
	}
	return out, nil
}
