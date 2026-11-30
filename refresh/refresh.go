// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package refresh lists one directory of a saved local listing again and
// writes the result as a new version of that listing: a part that holds the
// directory's rows, and those of the directories above it, and a complete
// manifest that names it beside the parts of the version it builds on. No
// file of the listing changes; the new version is a manifest under the
// listing's directory, named by its SHA-256, which reader.OpenDirVersion
// opens.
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

	"github.com/varveio/swath/internal/source/localfs"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/source"
)

var (
	// ErrIncompleteWalk means the reads do not prove the directory's whole
	// content: the walk failed, did not finish, handed on an Unread, left
	// rows unlocated or lacks the directory's own row; a symbolic link's
	// target the listing collected could not be read; or a directory above
	// it is absent, not a directory or could not be reached. The caller
	// refreshes a wider directory instead.
	ErrIncompleteWalk = errors.New("refresh: the walk does not prove the directory's content")
	// ErrRowBudgetExceeded means the rows exceeded Request.MaxRowBytes.
	ErrRowBudgetExceeded = errors.New("refresh: the rows exceeded the byte budget")
	// ErrIncompatibleDataset means the listing cannot take a refresh
	// soundly: it is not a local listing; its metadata tier or columns are
	// not ones a live walk here reads as the listing did; or a filter, an
	// exclusion or its scope means a key the walk does not find need not be
	// gone.
	ErrIncompatibleDataset = errors.New("refresh: the listing cannot take a refresh")
)

// Request names a directory to list again and the saved listing to put it
// in.
type Request struct {
	// Source is the listing's root as source/local.Open opened it.
	Source *source.Source
	// DatasetDir is the saved listing's directory.
	DatasetDir string
	// BaseManifestSHA256 names the version to build on, as
	// reader.OpenDirVersion takes it: 64 lowercase hex digits.
	BaseManifestSHA256 string
	// Prefix is the directory's key, a directory below the root: "a/b/".
	Prefix []byte
	// Workers is the walk's concurrency; 0 is the source's default.
	Workers int
	// MaxRowBytes bounds the rows held in memory until they are written,
	// each row charged 128 bytes plus its key and link target. It must be
	// positive. It does not bound the walk's own memory or the writer's.
	MaxRowBytes int64
	// Emit, which may be nil, receives every batch of the walk, serially;
	// a batch is borrowed and valid only during the call. An error it
	// returns stops the walk and the preparation, and is returned.
	Emit func(listing.WalkBatch) error
}

// Result is a version PrepareDirectory wrote.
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
	// Absent reports that the walk proved the directory absent: the new
	// version holds no key of it.
	Absent bool
}

// PrepareDirectory walks req.Prefix once, restates the rows of the
// directories above it, and writes a part and a complete manifest into
// req.DatasetDir: a version of the listing at req.BaseManifestSHA256 in
// which those rows replace the listing's. The new version is not current
// until the caller records Result.ManifestSHA256; PrepareDirectory changes
// no file the listing had.
//
// For the directory "f/" it replaces the key "f" and every key that begins
// with "f/"; for each directory "p/" above it and below the root, the keys
// "p" and "p/" alone. Names that sort between them, such as "f.txt", keep
// their rows. A directory the walk proves absent leaves its keys empty.
// Each replaced key range is recorded in extensions.swath.refreshed_ranges
// with the window of the read that restated it: the walk's for the
// directory, each lookup's own for a directory above it. The directories
// above it are looked up before the walk, so that a missing one fails the
// call before the walk's cost is spent.
//
// Each row holds what the listing's row of the same entry holds: it is
// read at the listing's metadata tier, with symbolic links' targets when
// the listing collected them. A tier or column a live walk does not read
// here, a listing that is not a local one, one filtered by anything but
// one_file_system, one with an exclusion meeting a replaced key and keys
// outside the listing's scope are ErrIncompatibleDataset. A walk that does
// not prove the directory's content, or a directory above it that is not
// there, is ErrIncompleteWalk; rows beyond req.MaxRowBytes are
// ErrRowBudgetExceeded; a malformed request is listing.ErrInvalidRequest.
// PrepareDirectory does not check that req.Source is the listing's root:
// that is the caller's to keep.
//
// The part is written as patches/<sha256 of its bytes>.parquet and the
// manifest as manifests/<sha256 of its bytes>.json, each created if absent
// and never replaced: a file already at the name must hold the same bytes,
// or the call fails. Each is written to a temporary file in its directory,
// synced, linked to its name and the directory synced, the part before the
// manifest, so everything is durable on return. Concurrent calls on one
// listing may share a part and each write its own manifest. On failure
// nothing names a new manifest the caller could take, and only the call's
// own temporary files are removed: a part it installed stays, unreferenced.
func PrepareDirectory(ctx context.Context, req Request) (Result, error) {
	if err := req.check(); err != nil {
		return Result{}, err
	}
	base, err := reader.OpenDirVersion(ctx, req.DatasetDir, req.BaseManifestSHA256, seekparquet.OpenOptions{})
	if err != nil {
		return Result{}, fmt.Errorf("refresh: the base version: %w", err)
	}
	defer base.Close()

	meta := base.Metadata()
	prefix := string(req.Prefix)
	ranges := replacedRanges(prefix)
	if err := admit(meta, ranges); err != nil {
		return Result{}, err
	}
	c, err := newCapture(req.Source, prefix, req.MaxRowBytes, meta.Collected)
	if err != nil {
		return Result{}, err
	}

	read, err := c.read(ctx, req.Workers, req.Emit)
	res := Result{Summary: read.summary, Absent: read.absent}
	if err != nil {
		return res, err
	}

	rep, err := writePart(ctx, req.DatasetDir, read.rows)
	if err != nil {
		return res, err
	}
	res.PublishedAt = time.Now().UTC().Truncate(time.Microsecond)
	manifest, err := newVersion(ctx, base, req.DatasetDir, rep, read.dated(ranges), res.PublishedAt)
	if err != nil {
		return res, err
	}
	if res.ManifestSHA256, err = writeManifest(ctx, req.DatasetDir, manifest); err != nil {
		return res, err
	}
	return res, nil
}

// check refuses a malformed request with listing.ErrInvalidRequest.
func (r *Request) check() error {
	switch {
	case r.Source == nil:
		return fmt.Errorf("%w: no source", listing.ErrInvalidRequest)
	case r.DatasetDir == "":
		return fmt.Errorf("%w: no dataset directory", listing.ErrInvalidRequest)
	case len(r.BaseManifestSHA256) != 64 || strings.Trim(r.BaseManifestSHA256, "0123456789abcdef") != "":
		return fmt.Errorf("%w: the base version is named by 64 lowercase hex digits", listing.ErrInvalidRequest)
	case len(r.Prefix) == 0:
		return fmt.Errorf("%w: the prefix must be a directory key below the root", listing.ErrInvalidRequest)
	case r.MaxRowBytes <= 0:
		return fmt.Errorf("%w: MaxRowBytes must be positive", listing.ErrInvalidRequest)
	}
	if err := localfs.CheckBase(string(r.Prefix)); err != nil {
		return fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	return nil
}
