// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io"
	"io/fs"
	"path"
	"slices"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/reader/view"
	"github.com/varveio/swath/source"
)

// A refresh is two halves, which Prepare runs one after the other in one
// process: a read of the prefix that writes the parts of its rows, and
// the snapshot that names them beside the parts of the snapshot it builds
// on. ReadPatch runs the first where the source is read, and ApplyPatch
// the second where the listing is kept, when they are not one machine:
// what passes between them is a Patch and the files it names.

// ErrInvalidPatch means a patch is not one ReadPatch wrote of the prefix
// it names for the snapshot it is applied to: it names another snapshot,
// its ranges are not those a read of its prefix replaces in the listing,
// a range is dated backwards or records a place outside it, a part is
// missing, named twice or holds other bytes than its digest, or its rows
// do not lie in the ranges in key order. Nothing is written for it.
var ErrInvalidPatch = errors.New("refresh: the patch is not a read of its prefix for this snapshot")

// ReadPatchRequest names a prefix to list again, for a saved listing that
// may be on another machine, and the directory to write the patch into.
type ReadPatchRequest struct {
	// Source is the listing's source, as for Prepare (Request.Source).
	Source *source.Source
	// BaseManifest is the manifest of the snapshot the patch is for, as
	// its bytes: the patch is admitted against it as Prepare admits a
	// request against the snapshot it builds on, and records its SHA-256
	// (Patch.BaseManifestSHA256). No part of the listing is read.
	BaseManifest []byte
	// PatchDir is an existing directory to write the patch's parts into,
	// under patches/, each named by the SHA-256 of its bytes as Prepare
	// names those it writes into a listing's directory; rows past
	// SortBuffer spill there too. The listing's own directory serves, and
	// so does any other on a filesystem that has hard links.
	PatchDir string
	// Prefix, Workers, SortBuffer, AllowUnread, AllowOtherDevice and Emit
	// are as for Prepare.
	Prefix           []byte
	Workers          int
	SortBuffer       int64
	AllowUnread      bool
	AllowOtherDevice bool
	Emit             func(listing.WalkBatch) error
}

// Patch is a read of a prefix ReadPatch wrote, for ApplyPatch to name in
// a new snapshot of the listing: the files of its rows and the key ranges
// they replace, each with the window of the read and the places it could
// not read. It is plain data, which encoding/json carries from one machine
// to another with the files it names; its shape is experimental, as the
// package is. A caller that decodes one from another machine bounds the
// bytes it reads.
type Patch struct {
	// BaseManifestSHA256 names the snapshot the patch is for: the SHA-256
	// of ReadPatchRequest.BaseManifest, 64 lowercase hex digits.
	BaseManifestSHA256 string `json:"base_manifest_sha256"`
	// Prefix is the prefix read (ReadPatchRequest.Prefix).
	Prefix []byte `json:"prefix_base64"`
	// Parts are the files of the rows read, in key order, each under the
	// directory the patch was written into.
	Parts []PatchPart `json:"parts"`
	// Ranges are the key ranges the patch replaces, in key order, as the
	// new snapshot records them (Result.Replaced).
	Ranges []reader.RefreshedRange `json:"ranges"`
}

// PatchPart is one file of a patch: Path is "patches/<sha256>.parquet",
// named by SHA256, the SHA-256 of its bytes.
type PatchPart struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

// ReadPatch lists req.Prefix of req.Source once, as Prepare does, and
// writes the parts of the rows read into req.PatchDir: the first half of
// Prepare, admitted against the snapshot whose manifest is
// req.BaseManifest. It returns the patch, and what the read reports of
// itself as Prepare returns it (Result's Summary, Absent, LeftOut and
// CompleteButLeftOut; the ranges are Patch.Ranges, and no snapshot is
// named). It refuses what Prepare refuses, with the same errors, and a
// prefix longer than reader.ManifestKeyBytes, which no patch has, with
// listing.ErrInvalidRequest. It leaves in req.PatchDir the parts a
// successful call names and, as Prepare does in a listing's directory,
// nothing else of its own; the caller removes them when the patch is not
// applied. A manifest that a reader at
// its default limits would not read is ErrIncompatibleDataset.
func ReadPatch(ctx context.Context, req ReadPatchRequest) (Patch, Result, error) {
	if err := req.check(); err != nil {
		return Patch{}, Result{}, err
	}
	lister, err := listerOf(req.Source)
	if err != nil {
		return Patch{}, Result{}, err
	}
	m, err := baseMetadata(req.BaseManifest)
	if err != nil {
		return Patch{}, Result{}, err
	}

	dir, err := dataset.OpenDir(req.PatchDir)
	if err != nil {
		return Patch{}, Result{}, fmt.Errorf("refresh: the patch directory: %w", err)
	}
	defer dir.Close()
	p, err := readPatch(ctx, req.listingRequest(), lister, m, dir, req.PatchDir)
	if err != nil {
		return Patch{}, p.result(), err
	}
	out := Patch{BaseManifestSHA256: m.Manifest.ManifestSHA256, Prefix: bytes.Clone(req.Prefix), Ranges: p.ranges}
	for _, rep := range p.reps {
		out.Parts = append(out.Parts, PatchPart{Path: rep.Path, SHA256: rep.SHA256})
	}
	return out, p.result(), nil
}

// check refuses a malformed request with listing.ErrInvalidRequest, as
// Request.check does, and a prefix no patch has (listingRequest.checkPatch).
func (r *ReadPatchRequest) check() error {
	switch {
	case r.Source == nil:
		return fmt.Errorf("%w: no source", listing.ErrInvalidRequest)
	case r.PatchDir == "":
		return fmt.Errorf("%w: no patch directory", listing.ErrInvalidRequest)
	case len(r.BaseManifest) == 0:
		return fmt.Errorf("%w: no base manifest", listing.ErrInvalidRequest)
	}
	return r.listingRequest().checkPatch()
}

// checkPatch is check, for a read whose patch ApplyPatch takes: its prefix
// no longer than a manifest's key (reader.ManifestKeyBytes) too, since for
// a local tree the ranges it replaces hold a key of each directory above
// it, whose bytes grow as the square of its depth.
func (lr listingRequest) checkPatch() error {
	if len(lr.prefix) > reader.ManifestKeyBytes {
		return fmt.Errorf("%w: the prefix is longer than a manifest's key (%d bytes)", listing.ErrInvalidRequest, reader.ManifestKeyBytes)
	}
	return lr.check()
}

// listingRequest is what req asks of its read.
func (r *ReadPatchRequest) listingRequest() listingRequest {
	return listingRequest{prefix: r.Prefix, workers: r.Workers, sortBuffer: r.SortBuffer, allowUnread: r.AllowUnread, allowOtherDevice: r.AllowOtherDevice, emit: r.Emit}
}

// baseMetadata is the metadata of the manifest b, read as a reader reads
// it at its default limits: what a read of the snapshot is admitted
// against. A manifest a reader would refuse is ErrIncompatibleDataset.
func baseMetadata(b []byte) (reader.Metadata, error) {
	parsed, err := seekparquet.ParseManifest(b, manifestLimits)
	if err != nil {
		return reader.Metadata{}, fmt.Errorf("%w: the base manifest would not open: %w", ErrIncompatibleDataset, err)
	}
	sum := sha256.Sum256(b)
	m, err := reader.ParseMetadata(seekparquet.Metadata{Key: parsed.Key, Version: parsed.Version, SchemaID: parsed.SchemaID, Parts: parsed.Parts,
		Extensions: parsed.Extensions, Manifest: bytes.Clone(b), ManifestSHA256: hex.EncodeToString(sum[:])})
	if err != nil {
		return reader.Metadata{}, fmt.Errorf("%w: the base manifest's extensions.swath would not read: %w", ErrIncompatibleDataset, err)
	}
	return m, nil
}

// ApplyPatchRequest names a patch to apply and the saved listing to apply
// it to.
type ApplyPatchRequest struct {
	// DatasetDir is the saved listing's directory, as for Prepare.
	DatasetDir string
	// BaseManifestSHA256 names the snapshot to build on, as for Prepare:
	// the one the patch must be for.
	BaseManifestSHA256 string
	// Patch is what ReadPatch returned, from wherever it ran.
	Patch Patch
	// PatchDir is the directory that holds the patch's files, at the
	// paths Patch.Parts gives: ReadPatchRequest.PatchDir, or a copy of it.
	// Exactly one of PatchDir and PatchFiles is set.
	PatchDir string
	// PatchFiles, set in place of PatchDir, opens the patch's files, for a
	// caller that holds them (in a directory handle it has verified, say)
	// and must not have them opened again by path. ApplyPatch opens each
	// of Patch.Parts from it once, in their order, by its Path, and closes
	// the file. It must open regular files only, following no link, which
	// ApplyPatch cannot check: it sees their bytes alone, whose digest it
	// checks on its own copy, as it does for PatchDir.
	//
	// A part that does not open is ErrInvalidPatch, whatever the cause,
	// which stays in the error's chain; once ctx has ended, the error is
	// ctx's alone. A read that fails once the part is open is not
	// ErrInvalidPatch, and its cause stays in the chain too. The copy takes
	// the size the file reports and ignores any bytes beyond it.
	//
	// A file that implements seekparquet.ContextBinder is read under
	// ApplyPatch's ctx, so that a read that waits can end with it. For any
	// other file ctx is checked only between reads, and a read that is
	// blocked is not interrupted. ApplyPatch sets no time limit of its own:
	// a bound on a reader that never progresses is the caller's.
	PatchFiles seekparquet.Source
	// Limits bound what the snapshot built on, the patch's parts and the
	// new snapshot's manifest may make the reader use, as
	// seekparquet.OpenOptions.Limits bound it: zero members are
	// reader.OpenSnapshot's defaults. The snapshot built on must open
	// within them, or ApplyPatch returns OpenSnapshot's error; a limit met
	// after it opens is taken for the patch's, and is ErrInvalidPatch.
	Limits seekparquet.Limits
	// NotBefore and NotAfter are when the read can have been made, by the
	// clock of this machine: no earlier than the base manifest was handed
	// to the reader, no later than the patch came back. Each range's
	// window is recorded within them, whatever the patch dates it. Both
	// are required, NotAfter not before NotBefore.
	NotBefore, NotAfter time.Time
}

// ApplyPatch writes the snapshot of the listing at req.DatasetDir that
// req.Patch makes of the snapshot req.BaseManifestSHA256 names: the second
// half of Prepare, which names the patch's parts in a complete manifest
// beside the parts of the snapshot it builds on. It returns what Prepare
// returns, less what the read reports of itself, which only ReadPatch
// returns: Result.Summary, Absent and CompleteButLeftOut are zero. The
// new snapshot, its manifest and its parts are written, durable, named
// and refused as Prepare writes, names and refuses them.
//
// The patch is taken as data that need not come from ReadPatch: it must
// be for that snapshot and admitted against it as Prepare admits a
// request, for the filters, tier and schema a listing of the source
// reads on any machine; its prefix no longer than a manifest's key
// (reader.ManifestKeyBytes); its ranges must be exactly those a read of its prefix replaces in the
// listing, by its key rule and around the listing's own output
// (Result.Replaced), each dated forwards and recording places only where
// its read walked, each place as a reader takes it in a manifest
// (reader.RefreshedRange.Check); and each part must be a regular file at
// patches/<sha256>.parquet, under req.PatchDir or as req.PatchFiles opens
// it, whose bytes have that SHA-256, named once, with rows, a part of the
// listing's schema whose every page decodes within req.Limits, its rows in
// the ranges in key order, each a row a reader of the listing reads. A
// patch that is not is ErrInvalidPatch, or ErrIncompatibleDataset where
// Prepare refuses the listing so. Each part is copied into a temporary
// file of the listing's directory, which needs room for them all, its
// digest checked against the bytes copied, and read there in full; only a
// patch that passes has its parts named and installed, and a refused one
// leaves no file in the directory. The patch's files are only read. Each
// range's window is recorded within req.NotBefore and req.NotAfter.
//
// Exactly one of req.PatchDir and req.PatchFiles is set: both, or neither,
// is listing.ErrInvalidRequest. The parts are held to the same rules
// whichever opens them. An error opening or reading a part is wrapped, so
// that errors.Is and errors.As find what the source returned. A part that
// does not open is ErrInvalidPatch, whatever the cause, a failure of the
// system included; an error reading a part once open is not, and is
// returned as a failed read. When ctx has ended by the time a part does
// not open, the error is ctx's alone.
func ApplyPatch(ctx context.Context, req ApplyPatchRequest) (Result, error) {
	if err := req.check(); err != nil {
		return Result{}, err
	}
	// The patch's times have no monotonic reading: the bounds are
	// compared with them by the wall clock alone.
	bounds := window{Started: req.NotBefore.Round(0), Finished: req.NotAfter.Round(0)}
	limits := req.Limits
	if limits.ManifestBytes == 0 {
		limits.ManifestBytes = manifestLimits.ManifestBytes
	}

	dir, err := dataset.OpenDir(req.DatasetDir)
	if err != nil {
		return Result{}, fmt.Errorf("refresh: the dataset directory: %w", err)
	}
	defer dir.Close()
	st := newStaging(dir, req.DatasetDir)
	defer st.remove()
	src := &stagedSource{Source: dir.Source(), staged: map[string]string{}}
	base, err := reader.OpenSnapshot(ctx, src, req.BaseManifestSHA256, seekparquet.OpenOptions{Limits: limits})
	if err != nil {
		return Result{}, fmt.Errorf("refresh: the base snapshot: %w", err)
	}
	defer base.Close()

	p, err := admitPatch(req.Patch, base.Metadata(), bounds)
	if err != nil {
		return Result{}, err
	}
	res := p.result()
	files := req.PatchFiles
	if files == nil {
		in, err := dataset.OpenDir(req.PatchDir)
		if err != nil {
			return res, fmt.Errorf("refresh: the patch directory: %w", err)
		}
		defer in.Close()
		files = in.Source()
	}
	if p.reps, err = st.ingest(ctx, src, files, req.Patch.Parts); err != nil {
		return res, err
	}
	p.install = func(ctx context.Context, m seekparquet.Manifest, manifest []byte) error {
		if err := src.check(ctx, m, len(manifest), limits); err != nil {
			return err
		}
		return src.install(st, p.reps)
	}
	res, err = applyPatch(ctx, dir, base, p, res)
	var unsupported *seekparquet.UnsupportedError
	if err != nil && !errors.Is(err, ErrInvalidPatch) && !errors.Is(err, ErrIncompatibleDataset) && (errors.Is(err, listing.ErrInvalidRequest) || errors.Is(err, seekparquet.ErrLimitExceeded) ||
		seekparquet.RefusalCodeOf(err) != "" || errors.As(err, &unsupported)) {
		// The parts, their order or their size: the patch's, never the
		// listing's, which its snapshot was opened from within the
		// limits.
		err = fmt.Errorf("%w: %w", ErrInvalidPatch, err)
	}
	return res, err
}

// check refuses a malformed request with listing.ErrInvalidRequest.
func (r *ApplyPatchRequest) check() error {
	switch {
	case r.DatasetDir == "":
		return fmt.Errorf("%w: no dataset directory", listing.ErrInvalidRequest)
	case r.PatchDir == "" && r.PatchFiles == nil:
		return fmt.Errorf("%w: no patch directory and no source of the patch's files", listing.ErrInvalidRequest)
	case r.PatchDir != "" && r.PatchFiles != nil:
		return fmt.Errorf("%w: both a patch directory and a source of the patch's files", listing.ErrInvalidRequest)
	case !isDigest(r.BaseManifestSHA256):
		return fmt.Errorf("%w: the base snapshot is named by 64 lowercase hex digits", listing.ErrInvalidRequest)
	case r.NotBefore.IsZero() || r.NotAfter.IsZero() || r.NotAfter.Round(0).Before(r.NotBefore.Round(0)):
		return fmt.Errorf("%w: no window for the read, NotBefore to NotAfter", listing.ErrInvalidRequest)
	}
	return nil
}

// admitPatch is pt as the second half of a refresh takes it (patch),
// admitted against m, the metadata of the snapshot it builds on, which it
// must be for: its prefix no longer than reader.ManifestKeyBytes and,
// with the snapshot, admitted as a base (admitBase); its ranges exactly
// the key ranges a read of the prefix replaces, around the listing's own
// output (aroundOwn), each one a reader takes
// (reader.RefreshedRange.Check), dated forwards, a directory above a
// local prefix with no place, and its window moved within bounds
// (window.within).
func admitPatch(pt Patch, m reader.Metadata, bounds window) (patch, error) {
	if pt.BaseManifestSHA256 != m.Manifest.ManifestSHA256 {
		return patch{}, fmt.Errorf("%w: it is for another snapshot", ErrInvalidPatch)
	}
	if err := (listingRequest{prefix: pt.Prefix}).checkPatch(); err != nil {
		return patch{}, fmt.Errorf("%w: %v", ErrInvalidPatch, err)
	}
	rule, ranges, own, err := admitBase(m, string(pt.Prefix))
	if errors.Is(err, listing.ErrInvalidRequest) {
		return patch{}, fmt.Errorf("%w: its prefix is not one of the listing's key rule", ErrInvalidPatch)
	}
	if err != nil {
		return patch{}, err
	}

	walked := len(ranges) - 1 // the ranges from this one on are the walked range's pieces
	want := append(ranges[:walked:walked], aroundOwn(ranges[walked], own)...)
	if len(pt.Ranges) != len(want) {
		return patch{}, fmt.Errorf("%w: it replaces %d ranges, and a read of its prefix replaces %d", ErrInvalidPatch, len(pt.Ranges), len(want))
	}
	p := patch{rule: rule, own: own, ranges: make([]reader.RefreshedRange, len(want))}
	for i, r := range pt.Ranges {
		switch err := r.Check(rule == entryKeys); {
		case !bytes.Equal(r.StartKey, want[i].Start) || !bytes.Equal(r.EndKey, want[i].End):
			return patch{}, fmt.Errorf("%w: its range %d is not one a read of its prefix replaces", ErrInvalidPatch, i)
		case err != nil:
			return patch{}, fmt.Errorf("%w: its range %d: %w", ErrInvalidPatch, i, err)
		case i < walked && r.Partial():
			return patch{}, fmt.Errorf("%w: its range %d, a directory above the prefix, records a place", ErrInvalidPatch, i)
		}
		w := window{Started: r.ListingStartedAt, Finished: r.ListingFinishedAt}.within(bounds)
		r.ListingStartedAt, r.ListingFinishedAt = w.Started, w.Finished
		p.ranges[i] = r
	}
	return p, nil
}

// CheckPatchBase refuses, before anything is read, the snapshot whose
// manifest is baseManifest as ApplyPatch refuses every patch of a read of
// prefix built on it, and ReadPatch such a read: a prefix no patch has, or
// not of the listing's key rule, is listing.ErrInvalidRequest, and a
// snapshot that cannot take the read is ErrIncompatibleDataset. A snapshot
// it admits may still be refused by the read, when the source is not
// listed as the snapshot was.
func CheckPatchBase(baseManifest, prefix []byte) error {
	if err := (listingRequest{prefix: prefix}).checkPatch(); err != nil {
		return err
	}
	m, err := baseMetadata(baseManifest)
	if err != nil {
		return err
	}
	_, _, _, err = admitBase(m, string(prefix))
	return err
}

// admitBase is the key rule of m, the metadata of a snapshot a patch of a
// read of prefix builds on, and the ranges and own output that read
// replaces (admitRanges), for the filters a listing of the source applies
// of itself (keyRule.filters): the prefix as admit admits a request's
// (admitPrefix), and the listing one a read of current objects replaces,
// with the columns it collected recorded, at a stat tier for a local tree
// and at none for an object store.
func admitBase(m reader.Metadata, prefix string) (keyRule, []keyRange, []string, error) {
	rule, err := admitPrefix(m, prefix)
	if err != nil {
		return 0, nil, nil, err
	}
	// What a read where the source is refuses on any machine
	// (live.ErrNotAsListed), read here from the listing's metadata: a
	// listing of versions; one that records no list of the columns it
	// collected; an object store's that records a metadata tier; and a
	// local one at no stat tier, since a held root is read at one.
	spec, _ := reader.Schema(m.SchemaID)
	c := m.Collected
	switch {
	case !spec.UniqueKeys:
		return 0, nil, nil, fmt.Errorf("%w: a listing of versions", ErrIncompatibleDataset)
	case c == nil || c.Columns == nil:
		return 0, nil, nil, fmt.Errorf("%w: its manifest records no list of collected columns", ErrIncompatibleDataset)
	case rule != entryKeys && c.Metadata != nil:
		return 0, nil, nil, fmt.Errorf("%w: an object store's listing records a metadata tier", ErrIncompatibleDataset)
	case rule == entryKeys && (c.Metadata == nil || !slices.Contains([]string{"stat", "statx", "links"}, *c.Metadata)):
		return 0, nil, nil, fmt.Errorf("%w: a local listing at no stat tier", ErrIncompatibleDataset)
	}
	ranges, own, err := admitRanges(m, rule, prefix, rule.filters())
	return rule, ranges, own, err
}

// ingest copies each of parts, opened from files, into a temporary file of
// the staging's own (staging.copy), its digest checked, and stages it in
// src at the name it is to be installed under: what the manifest names,
// which src reads from the temporary file until it is installed
// (stagedSource.install). It returns them as a manifest's replacement
// files, in their order.
func (st *staging) ingest(ctx context.Context, src *stagedSource, files seekparquet.Source, parts []PatchPart) ([]seekparquet.Replacement, error) {
	reps := make([]seekparquet.Replacement, len(parts))
	for i, part := range parts {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		_, seen := src.staged[part.Path]
		if !isDigest(part.SHA256) || part.Path != path.Join(partDir, part.SHA256+".parquet") || seen {
			return nil, fmt.Errorf("%w: its part %d is not named patches/<sha256>.parquet once", ErrInvalidPatch, i)
		}
		tmp, err := st.copy(ctx, files, part.Path, part.SHA256)
		if err != nil {
			return nil, err
		}
		src.staged[part.Path] = tmp
		reps[i] = seekparquet.Replacement{Path: part.Path, SHA256: part.SHA256}
	}
	return reps, nil
}

// copy writes the file at name in src into the staging's next temporary
// file, synced, and returns that file's name: refused, as ErrInvalidPatch,
// when src does not open it or its bytes do not have the SHA-256 sum,
// before the file is synced. It stops once ctx ends: between reads, and
// within one when the file src opens can bind its reads to ctx.
func (st *staging) copy(ctx context.Context, src seekparquet.Source, name, sum string) (string, error) {
	in, err := src.Open(ctx, name)
	switch {
	case err != nil && ctx.Err() != nil:
		return "", ctx.Err()
	case err != nil:
		return "", fmt.Errorf("%w: its part %s: %w", ErrInvalidPatch, name, err)
	}
	defer in.Close()

	out, tmp, err := st.create(name)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	_, err = io.Copy(io.MultiWriter(out, h), ctxReader{ctx, io.NewSectionReader(boundTo(ctx, in), 0, in.Size())})
	got := hex.EncodeToString(h.Sum(nil))
	if err == nil && got == sum {
		err = faults.Sync(out)
	}
	if err = errors.Join(err, out.Close()); err != nil {
		return "", fmt.Errorf("refresh: %w", err)
	}
	if got != sum {
		return "", fmt.Errorf("%w: its part %s holds other bytes (sha256 %s)", ErrInvalidPatch, name, got)
	}
	return tmp, nil
}

// boundTo returns file bound to ctx when it is a seekparquet.ContextBinder.
func boundTo(ctx context.Context, file io.ReaderAt) io.ReaderAt {
	if b, ok := file.(seekparquet.ContextBinder); ok {
		return b.WithContext(ctx)
	}
	return file
}

// ctxReader is r, whose reads fail once ctx ends.
type ctxReader struct {
	ctx context.Context
	r   io.Reader
}

func (c ctxReader) Read(p []byte) (int, error) {
	if err := c.ctx.Err(); err != nil {
		return 0, err
	}
	return c.r.Read(p)
}

// stagedSource is a listing's directory as a seekparquet.Source in which
// a patch's parts, copied into temporary files and not yet installed, are
// read at the names they are to be installed under, and the manifest of
// the parts alone (stagedSource.check) is read at checkManifest.
type stagedSource struct {
	seekparquet.Source

	// staged is the temporary file in patches/ of each part, by the path
	// the manifest names it at.
	staged map[string]string
	// manifest is the manifest at checkManifest, nil until check.
	manifest []byte
}

// checkManifest is where a stagedSource serves the manifest of the parts
// it stages, which no listing's directory holds.
const checkManifest = manifestDir + "/staged-parts.json"

// Open opens a staged part from its temporary file, the manifest of the
// staged parts from memory, and any other name from the directory.
func (s *stagedSource) Open(ctx context.Context, name string) (seekparquet.SourceFile, error) {
	if tmp, ok := s.staged[name]; ok {
		return s.Source.Open(ctx, path.Join(partDir, tmp))
	}
	if name == checkManifest && s.manifest != nil {
		return memoryFile{bytes.NewReader(s.manifest)}, nil
	}
	return s.Source.Open(ctx, name)
}

// check holds the new snapshot's manifest m, of size bytes, to limits,
// and reads the staged parts as it names them, in full, within limits, as
// the reader of a listing reads them: the manifest of their entries alone is opened
// (reader.Open), its parts checked against the listing's schema
// (reader.Dataset.CheckSchema) and validated in full (seekparquet.Validate,
// LevelFull: every key in order within its entry's bounds, which
// ReplaceSpans read in the ranges, and every page of every column
// decoded), and every row read as a listing's row (view.Inventory.Walk),
// by one worker, as limits bound one. A part m does not name has no rows.
// A part any of that refuses, or that passes limits, is ErrInvalidPatch.
func (s *stagedSource) check(ctx context.Context, m seekparquet.Manifest, size int, limits seekparquet.Limits) error {
	const where = "the new snapshot's manifest"
	switch {
	case int64(size) > limits.ManifestBytes:
		return &seekparquet.LimitError{Limit: seekparquet.LimitManifestBytes, Value: int64(size), Max: limits.ManifestBytes, Detail: where}
	case limits.Parts > 0 && len(m.Parts) > limits.Parts:
		return &seekparquet.LimitError{Limit: seekparquet.LimitParts, Value: int64(len(m.Parts)), Max: int64(limits.Parts), Detail: where}
	case len(s.staged) == 0:
		return nil
	}
	var staged []seekparquet.PartEntry
	named := map[string]bool{}
	for _, e := range m.Parts {
		if _, ok := s.staged[e.File.Path]; ok {
			staged = append(staged, e)
			named[e.File.Path] = true
		}
	}
	for name := range s.staged {
		if !named[name] {
			return fmt.Errorf("%w: its part %s has no rows", ErrInvalidPatch, name)
		}
	}
	m.Parts = staged
	var err error
	if s.manifest, err = seekparquet.MarshalManifest(m); err != nil {
		return fmt.Errorf("refresh: %w", err)
	}

	opt := seekparquet.OpenOptions{Limits: limits, ManifestPath: checkManifest}
	d, err := reader.Open(ctx, s, opt)
	if err != nil {
		return invalidPart(ctx, err)
	}
	defer d.Close()
	if err := d.CheckSchema(ctx); err != nil {
		return invalidPart(ctx, err)
	}
	report, err := seekparquet.Validate(ctx, s, seekparquet.ValidateOptions{Level: seekparquet.LevelFull, Limits: opt.Limits, ManifestPath: checkManifest})
	if err != nil {
		return invalidPart(ctx, err)
	}
	for _, level := range report.Levels {
		switch {
		case level.Result == seekparquet.ResultFailed:
			return fmt.Errorf("%w: %w", ErrInvalidPatch, level.Failure)
		case level.Result == seekparquet.ResultIncomplete && level.Err != nil:
			return invalidPart(ctx, level.Err)
		case level.Result == seekparquet.ResultIncomplete:
			return fmt.Errorf("%w: its parts: %s", ErrInvalidPatch, level.Reason)
		}
	}
	inv, err := view.Open(d)
	if err != nil {
		return invalidPart(ctx, err)
	}
	var prefix []byte
	if scope := d.Metadata().Scope; scope != nil && scope.Kind != nil && *scope.Kind == "prefix" && scope.Prefix != nil {
		prefix = []byte(*scope.Prefix)
	}
	_, err = inv.Walk(ctx, listing.WalkRequest{Prefix: prefix, Workers: 1}, func(listing.WalkBatch) error { return nil })
	if err != nil {
		return invalidPart(ctx, err)
	}
	return nil
}

// invalidPart is err, met reading a staged part, as ErrInvalidPatch: the
// part's fault, unless ctx ended or the system failed to read the file.
func invalidPart(ctx context.Context, err error) error {
	var pathErr *fs.PathError
	if ctx.Err() != nil || errors.As(err, &pathErr) {
		return err
	}
	return fmt.Errorf("%w: its parts: %w", ErrInvalidPatch, err)
}

// install installs the staged part of each of reps, in their order, under
// its name (staging.install), which src then reads from there.
func (s *stagedSource) install(st *staging, reps []seekparquet.Replacement) error {
	for _, r := range reps {
		if _, err := st.install(s.staged[r.Path], r.SHA256); err != nil {
			return err
		}
		delete(s.staged, r.Path)
	}
	return nil
}

// memoryFile is bytes in memory as a seekparquet.SourceFile.
type memoryFile struct{ *bytes.Reader }

func (memoryFile) Close() error { return nil }
