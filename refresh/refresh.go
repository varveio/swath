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
// A directory whose entries change during the walk (one renamed or
// replaced between the directory's read and the entry's stat) can make a
// refresh incomplete (ErrIncompleteWalk); the caller may simply try again.
//
// The API is experimental: it may change in any release.
package refresh

import (
	"context"
	"errors"
	"fmt"
	"strings"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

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
	ErrIncompleteWalk = errors.New("refresh: the walk does not prove the prefix's content")
	// ErrRowBudgetExceeded means the rows exceeded Request.MaxRowBytes.
	ErrRowBudgetExceeded = errors.New("refresh: the rows exceeded the byte budget")
	// ErrIncompatibleDataset means the listing cannot take a refresh
	// soundly from this source: it is a listing of another kind of source,
	// of another bucket or root, or of versions; its metadata tier or
	// columns are not ones a live walk here reads as the listing did; a
	// filter, an exclusion or its scope means a key the walk does not find
	// need not be gone; or the source cannot be walked as the listing was
	// (a Cloudflare R2 bucket, an Azure hierarchical namespace).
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
// the key ranges the prefix names. The new version is not current until
// the caller records Result.ManifestSHA256; Prepare changes no file the
// listing had. The caller does not tell the kind of source: Prepare reads
// it from req.Source, and applies that kind's key rule.
//
// An object store (S3 and S3-compatible stores, Google Cloud Storage, a
// flat Azure Blob namespace): for the prefix "p" it replaces every key
// that begins with "p", one half-open key range, and nothing else; a
// prefix no key begins with leaves the range empty, dated by the walk.
// The walk is the source's own (source.Source.Walk) on the range engine,
// concurrent across key ranges, and must prove the range's whole content:
// every page read to the end of its range, no page abandoned (a page
// whose retries are spent fails the walk) and nothing unread. Each row
// holds every column a full listing of the same object writes: the rows
// are the provider's own, with the optional columns the listing
// collected (S3's owner, Azure's metadata, tags and immutability). The
// listing must be one of current objects of the same provider and bucket
// (for Azure, account and container) as req.Source, as its manifest's
// source records them: an endpoint the manifest does not record is the
// caller's to keep the same. A listing of versions, generations or
// soft-deleted blobs, one filtered by anything, one with an exclusion
// that meets the range, one whose scope is a prefix that the request's
// does not begin with, one whose collected columns a walk here does not
// read, a Cloudflare R2 bucket and an Azure hierarchical namespace are
// ErrIncompatibleDataset.
//
// A local root: for the directory "f/" it replaces the key "f" and every
// key that begins with "f/"; for each directory "p/" above it and below
// the root, the keys "p" and "p/" alone. Names that sort between them,
// such as "f.txt", keep their rows. A directory the walk proves absent
// leaves its keys empty. The walk reaches the directory by one descent
// from the source's root: each directory on the way is opened by name
// from the one opened before it, never following a symbolic link and on
// the root's device, its name must be one its parent lists, byte for
// byte (so a case-insensitive filesystem's "Docs/" is not restated as
// "docs/"), naming the directory opened, and its row is a stat of that
// descriptor; the walk then reads the directory from the descriptor the
// descent opened. Only the directory itself may be absent: a directory
// above it that is absent, not a directory, spelled otherwise, replaced
// during the descent or not reachable is ErrIncompleteWalk, before the
// walk's cost is spent. Each row holds what the listing's row of the same
// entry holds: it is read at the listing's metadata tier, with symbolic
// links' targets when the listing collected them, a FIFO, socket or
// device as its own kind. A tier or column a live walk does not read
// here, a listing filtered by anything but one_file_system, one with an
// exclusion that meets a replaced key or could (a name that was not
// UTF-8, which the manifest spells with U+FFFD), and a listing whose
// scope is not the whole root (a held root listed under a key prefix) are
// ErrIncompatibleDataset. A listing records its root only as source.uri.
// When that is an absolute path naming a directory now, req.Source must
// hold that directory (the same device and inode), or the call is
// ErrIncompatibleDataset. A URI that is a label (a held root's), or a
// path no longer there, checks nothing: that req.Source is the listing's
// root is then the caller's to keep. A prefix longer than a listing keeps
// a key (32 KiB) is listing.ErrUnsupported.
//
// For either kind, each replaced key range is recorded in
// extensions.swath.refreshed_ranges with the window of the read that
// restated it: the walk's for the prefix, each directory's own open and
// stat for one above a local directory. A manifest that records no list
// of collected columns, or a new manifest a reader would refuse at its
// default limits, is ErrIncompatibleDataset; a walk that does not prove
// the prefix's content is ErrIncompleteWalk. Rows, and the replaced key
// ranges, beyond req.MaxRowBytes are ErrRowBudgetExceeded, the ranges
// checked before anything is read; a malformed request is
// listing.ErrInvalidRequest.
//
// req.DatasetDir is opened once, on Linux and macOS (elsewhere the call is
// listing.ErrUnsupported), and everything the call reads and writes there
// is reached from that open directory one name at a time, never following
// a symbolic link: a rename of it during the call does not move the
// writes, and a manifests or patches that is not a directory of its own is
// refused. The part is written as patches/<sha256 of its bytes>.parquet
// and the manifest as manifests/<sha256 of its bytes>.json, each created
// if absent and never replaced: a file already at the name must be a
// regular file holding the same bytes (opened without blocking, so a FIFO
// there is refused, not waited on), which is then synced, or the call
// fails. Each is written to a temporary file in its directory, synced and
// linked to its name; the directory is synced through the descriptor it
// was written through, must still be the one at its name, and the dataset
// directory is synced, the part before the manifest, so everything is
// durable on return. Concurrent calls on one listing may share a part and
// each write its own manifest. A failed call removes its own temporary
// files and nothing else: a part it installed stays, unreferenced, and
// when a sync after the manifest's link fails, the complete manifest is
// visible under its name though the call reports the failure. A crash can
// leave temporary files (".part-*.tmp", ".manifest-*.tmp") in those
// directories; Prune removes them, and versions no longer kept.
func Prepare(ctx context.Context, req Request) (Result, error) {
	if err := req.check(); err != nil {
		return Result{}, err
	}
	k, err := kindOf(req.Source)
	if err != nil {
		return Result{}, err
	}
	prefix := string(req.Prefix)
	ranges, held, err := k.replaced(prefix, req.MaxRowBytes)
	if err != nil {
		return Result{}, err
	}

	dir, err := openDatasetDir(req.DatasetDir)
	if err != nil {
		return Result{}, fmt.Errorf("refresh: the dataset directory: %w", err)
	}
	defer dir.Close()
	base, err := reader.OpenVersion(ctx, dir.source(), req.BaseManifestSHA256, seekparquet.OpenOptions{})
	if err != nil {
		return Result{}, fmt.Errorf("refresh: the base version: %w", err)
	}
	defer base.Close()

	meta := base.Metadata()
	if err := admitCoverage(meta.Coverage, k.filtered, ranges); err != nil {
		return Result{}, err
	}
	w, err := k.admit(meta, prefix, req.MaxRowBytes-held)
	if err != nil {
		return Result{}, err
	}

	read, err := w.read(ctx, req.Workers, req.Emit)
	res := Result{Summary: read.summary, Absent: read.absent}
	if err != nil {
		return res, err
	}

	rep, err := read.write(ctx, dir)
	if err != nil {
		return res, err
	}
	publishedAt := time.Now().UTC().Truncate(time.Microsecond)
	dated, err := read.dated(ranges)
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

// kind is what a refresh does that depends on the kind of its source: a
// local root (localKind) or an object store's bucket (objectKind).
type kind interface {
	// replaced is the key ranges a refresh of prefix replaces, in key
	// order, and their bytes, which budget must hold: checked before they
	// are built, ErrRowBudgetExceeded. A prefix of the wrong form for the
	// kind is listing.ErrInvalidRequest.
	replaced(prefix string, budget int64) ([]keyRange, int64, error)
	// filtered reports whether a listing filtered by f takes a refresh
	// (admitCoverage).
	filtered(f reader.Filter) bool
	// admit refuses, with ErrIncompatibleDataset, a listing whose rows a
	// read of prefix here does not reproduce, or which the source is not
	// the source of, and returns the read that does, its rows held within
	// budget bytes.
	admit(m reader.Metadata, prefix string, budget int64) (walker, error)
}

// walker is one admitted read of a prefix.
type walker interface {
	// read walks the prefix once with workers, handing emit every batch,
	// and returns what it read. The summary is the walk's whenever the
	// walk ran, also with an error.
	read(ctx context.Context, workers int, emit func(listing.WalkBatch) error) (reading, error)
}

// reading is what a walker read: the walk's summary, whether it found
// nothing at the prefix, the window of the read that restated each of the
// kind's replaced ranges, in order, and how to write the rows read as a
// part of the listing.
type reading struct {
	summary listing.WalkSummary
	absent  bool
	windows []window
	write   func(context.Context, *datasetDir) (seekparquet.Replacement, error)
}

// window is when a read ran.
type window struct {
	started, finished time.Time
}

// kindOf is the kind of src's store: listing.ErrUnsupported for one no
// refresh lists.
func kindOf(src *source.Source) (kind, error) {
	store := (*live.Source)(src).Store()
	if k, ok := localKindOf(store); ok {
		return k, nil
	}
	if k, ok := objectKindOf(store); ok {
		return k, nil
	}
	return nil, fmt.Errorf("%w: a refresh of this kind of source", listing.ErrUnsupported)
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

// dated is ranges, the kind's replaced ranges, each with the window of
// the read that restated it (reading.windows). A window whose end
// precedes its start on the wall clock, which a clock stepped back during
// the read gives (the monotonic clock hides it from time.Time's
// comparisons, and a manifest keeps wall times only), dates nothing: it is
// ErrIncompleteWalk.
func (r *reading) dated(ranges []keyRange) ([]datedRange, error) {
	if len(r.windows) != len(ranges) {
		return nil, fmt.Errorf("refresh: %d windows for %d ranges", len(r.windows), len(ranges))
	}
	out := make([]datedRange, len(ranges))
	for i, kr := range ranges {
		w := r.windows[i]
		if w.finished.Round(0).Before(w.started.Round(0)) {
			return nil, fmt.Errorf("%w: the wall clock went back during the read (%v to %v)", ErrIncompleteWalk, w.started.Round(0), w.finished.Round(0))
		}
		out[i] = datedRange{keyRange: kr, window: w}
	}
	return out, nil
}
