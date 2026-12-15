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
	"path"
	"strings"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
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

// PatchRequest names a prefix to list again, for a saved listing that may
// be on another machine, and the directory to write the patch into.
type PatchRequest struct {
	// Source is the listing's source, as for Prepare (Request.Source).
	Source *source.Source
	// BaseManifest is the manifest of the snapshot the patch is for, as
	// its bytes: the patch is admitted against it as Prepare admits a
	// request against the snapshot it builds on, and records its SHA-256
	// (Patch.BaseManifestSHA256). No part of the listing is read.
	BaseManifest []byte
	// Dir is an existing directory to write the patch's parts into, under
	// patches/, each named by the SHA-256 of its bytes as Prepare names
	// those it writes into a listing's directory; rows past SortBuffer
	// spill there too. The listing's own directory serves, and so does
	// any other on a filesystem that has hard links.
	Dir string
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
// a new snapshot of the listing: the files of its rows, the key ranges
// they replace with the window of the read and the places it could not
// read, and what the read reports. It is plain data, which encoding/json
// carries from one machine to another with the files it names.
type Patch struct {
	// BaseManifestSHA256 names the snapshot the patch is for: the SHA-256
	// of PatchRequest.BaseManifest, 64 lowercase hex digits.
	BaseManifestSHA256 string `json:"base_manifest_sha256"`
	// Prefix is the prefix read (PatchRequest.Prefix).
	Prefix []byte `json:"prefix_base64"`
	// Parts are the files of the rows read, in key order, each under the
	// directory the patch was written into.
	Parts []PatchPart `json:"parts"`
	// Ranges are the key ranges the patch replaces, in key order, as the
	// new snapshot records them (Result.Replaced).
	Ranges []reader.RefreshedRange `json:"ranges"`
	// Summary, Absent, LeftOut and CompleteButLeftOut are the read's, as
	// Prepare returns them (Result).
	Summary            listing.WalkSummary `json:"summary"`
	Absent             bool                `json:"absent,omitempty"`
	LeftOut            []string            `json:"left_out,omitempty"`
	CompleteButLeftOut bool                `json:"complete_but_left_out,omitempty"`
}

// PatchPart is one file of a patch: "patches/<sha256>.parquet", named by
// the SHA-256 of its bytes.
type PatchPart struct {
	Path   string `json:"path"`
	SHA256 string `json:"sha256"`
}

// ReadPatch lists req.Prefix of req.Source once, as Prepare does, and
// writes the parts of the rows read into req.Dir: the first half of
// Prepare, admitted against the snapshot whose manifest is
// req.BaseManifest. It refuses what Prepare refuses, with the same
// errors, and leaves in req.Dir the parts a successful call names and,
// as Prepare does in a listing's directory, nothing else of its own;
// the caller removes them when the patch is not applied. A manifest that
// a reader at its default limits would not read is ErrIncompatibleDataset.
func ReadPatch(ctx context.Context, req PatchRequest) (Patch, error) {
	if err := req.check(); err != nil {
		return Patch{}, err
	}
	lister, err := listerOf(req.Source)
	if err != nil {
		return Patch{}, err
	}
	m, err := baseMetadata(req.BaseManifest)
	if err != nil {
		return Patch{}, err
	}

	dir, err := dataset.OpenDir(req.Dir)
	if err != nil {
		return Patch{}, fmt.Errorf("refresh: the patch directory: %w", err)
	}
	defer dir.Close()
	p, err := readPatch(ctx, req.listingRequest(), lister, m, dir, req.Dir)
	res := p.result()
	out := Patch{BaseManifestSHA256: m.Manifest.ManifestSHA256, Prefix: bytes.Clone(req.Prefix), Summary: res.Summary, Absent: res.Absent, LeftOut: res.LeftOut,
		CompleteButLeftOut: res.CompleteButLeftOut}
	if err != nil {
		return out, err
	}
	for _, r := range p.dated {
		out.Ranges = append(out.Ranges, r.recorded())
	}
	for _, rep := range p.reps {
		out.Parts = append(out.Parts, PatchPart{Path: rep.Path, SHA256: rep.SHA256})
	}
	return out, nil
}

// check refuses a malformed request with listing.ErrInvalidRequest, as
// Request.check does.
func (r *PatchRequest) check() error {
	switch {
	case r.Source == nil:
		return fmt.Errorf("%w: no source", listing.ErrInvalidRequest)
	case r.Dir == "":
		return fmt.Errorf("%w: no patch directory", listing.ErrInvalidRequest)
	case len(r.BaseManifest) == 0:
		return fmt.Errorf("%w: no base manifest", listing.ErrInvalidRequest)
	}
	return r.listingRequest().check()
}

// listingRequest is what req asks of its read.
func (r *PatchRequest) listingRequest() listingRequest {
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

// ApplyRequest names a patch to apply and the saved listing to apply it
// to.
type ApplyRequest struct {
	// DatasetDir is the saved listing's directory, as for Prepare.
	DatasetDir string
	// BaseManifestSHA256 names the snapshot to build on, as for Prepare:
	// the one the patch is for.
	BaseManifestSHA256 string
	// Patch is what ReadPatch returned, from wherever it ran.
	Patch Patch
	// PatchDir is the directory that holds the patch's files, at the
	// paths Patch.Parts gives: PatchRequest.Dir, or a copy of it.
	PatchDir string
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
// beside the parts of the snapshot it builds on, and returns what Prepare
// returns. The new snapshot, its manifest and its parts are written,
// durable, named and refused as Prepare writes, names and refuses them.
//
// The patch is taken as data that need not come from ReadPatch: it must
// be for that snapshot and admitted against it as Prepare admits a
// request, for the filters a listing of the source applies of itself; its
// ranges must be exactly those a read of its prefix replaces in the
// listing, by its key rule and around the listing's own output
// (Result.Replaced), each dated forwards and recording places only where
// its read walked, each place as a reader takes it in a manifest
// (reader.RefreshedRange.Check); and each part must be a regular file at patches/<sha256>.parquet under
// req.PatchDir whose bytes have that SHA-256, named once, its rows in the
// ranges in key order as ReplaceSpans checks them. A patch that is not is
// ErrInvalidPatch, as is a part that is not a valid part of the listing's
// schema. Each part is copied into the listing's directory, its digest
// checked against the bytes copied, before it is named; req.PatchDir is
// only read.
//
// Each range's window is recorded within req.NotBefore and req.NotAfter.
// What the read reports of itself (Result.Summary, Absent and
// CompleteButLeftOut) is returned as the patch states it, unchecked.
func ApplyPatch(ctx context.Context, req ApplyRequest) (Result, error) {
	if err := req.check(); err != nil {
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

	p, err := admitPatch(req.Patch, base.Metadata(), window{Started: req.NotBefore, Finished: req.NotAfter})
	if err != nil {
		return Result{}, err
	}
	res := p.result()
	if p.reps, err = ingest(ctx, dir, req.DatasetDir, req.PatchDir, req.Patch.Parts); err != nil {
		return res, err
	}
	res, err = applyPatch(ctx, dir, base, p, res)
	if err != nil && (errors.Is(err, listing.ErrInvalidRequest) || seekparquet.RefusalCodeOf(err) != "") {
		// The parts or their order: the patch's, never the listing's,
		// which its snapshot was opened from.
		err = fmt.Errorf("%w: %w", ErrInvalidPatch, err)
	}
	return res, err
}

// check refuses a malformed request with listing.ErrInvalidRequest.
func (r *ApplyRequest) check() error {
	switch {
	case r.DatasetDir == "":
		return fmt.Errorf("%w: no dataset directory", listing.ErrInvalidRequest)
	case r.PatchDir == "":
		return fmt.Errorf("%w: no patch directory", listing.ErrInvalidRequest)
	case !isDigest(r.BaseManifestSHA256):
		return fmt.Errorf("%w: the base snapshot is named by 64 lowercase hex digits", listing.ErrInvalidRequest)
	case r.NotBefore.IsZero() || r.NotAfter.IsZero() || r.NotAfter.Before(r.NotBefore):
		return fmt.Errorf("%w: no window for the read, NotBefore to NotAfter", listing.ErrInvalidRequest)
	case r.Patch.BaseManifestSHA256 != r.BaseManifestSHA256:
		return fmt.Errorf("%w: it is for another snapshot", ErrInvalidPatch)
	}
	return nil
}

// admitPatch is pt as the second half of a refresh takes it (patch),
// admitted against m, the metadata of the snapshot it builds on: its
// prefix as admit admits a request's (admitPrefix), its listing's
// coverage for the filters a listing of the source applies of itself
// (admitRanges, keyRule.filters); its ranges exactly the key ranges a
// read of the prefix replaces, around the listing's own output
// (leaveOut), each one a reader takes (reader.RefreshedRange.Check),
// dated forwards, a directory above a local prefix with no place, and
// its window moved within bounds (window.within); and what the read
// reports.
func admitPatch(pt Patch, m reader.Metadata, bounds window) (patch, error) {
	prefix := string(pt.Prefix)
	if len(prefix) == 0 || strings.IndexByte(prefix, 0) >= 0 {
		return patch{}, fmt.Errorf("%w: its prefix is empty or holds a NUL byte", ErrInvalidPatch)
	}
	rule, err := admitPrefix(m, prefix)
	if errors.Is(err, listing.ErrInvalidRequest) {
		return patch{}, fmt.Errorf("%w: its prefix is not one of the listing's key rule", ErrInvalidPatch)
	}
	if err != nil {
		return patch{}, err
	}
	ranges, own, err := admitRanges(m, rule, prefix, rule.filters())
	if err != nil {
		return patch{}, err
	}

	want := append(ranges[:len(ranges)-1:len(ranges)-1], keysOf(leaveOut(datedRange{keyRange: ranges[len(ranges)-1]}, own, rule == entryKeys))...)
	if len(pt.Ranges) != len(want) {
		return patch{}, fmt.Errorf("%w: it replaces %d ranges, and a read of its prefix replaces %d", ErrInvalidPatch, len(pt.Ranges), len(want))
	}
	p := patch{rule: rule, summary: pt.Summary, absent: pt.Absent, own: own, completeButOwn: pt.CompleteButLeftOut, dated: make([]datedRange, len(want))}
	walked := len(ranges) - 1 // the ranges from this one on are the walked range's pieces
	for i, r := range pt.Ranges {
		d := datedOf(r)
		switch err := r.Check(rule == entryKeys); {
		case !bytes.Equal(d.Start, want[i].Start) || !bytes.Equal(d.End, want[i].End):
			return patch{}, fmt.Errorf("%w: its range %d is not one a read of its prefix replaces", ErrInvalidPatch, i)
		case err != nil:
			return patch{}, fmt.Errorf("%w: its range %d: %w", ErrInvalidPatch, i, err)
		case i < walked && r.Partial():
			return patch{}, fmt.Errorf("%w: its range %d, a directory above the prefix, records a place", ErrInvalidPatch, i)
		}
		d.window = d.window.within(bounds)
		p.dated[i] = d
	}
	return p, nil
}

// keysOf are the key ranges of rs.
func keysOf(rs []datedRange) []keyRange {
	out := make([]keyRange, len(rs))
	for i, r := range rs {
		out[i] = r.keyRange
	}
	return out
}

// datedOf is the dated range r records (recorded).
func datedOf(r reader.RefreshedRange) datedRange {
	out := datedRange{keyRange: keyRange{Start: r.StartKey, End: r.EndKey}, window: window{Started: r.ListingStartedAt, Finished: r.ListingFinishedAt},
		gaps: gaps{list: r.Unread, truncated: r.UnreadTruncated}}
	if r.UnreadTruncated {
		if r.Unreadable != nil {
			out.gaps.count = *r.Unreadable
		} else {
			out.gaps.countUnknown = true
		}
	}
	return out
}

// ingest copies each of parts from the directory at from into the
// listing's directory d, opened at at, as a staging writes a part
// (staging): into a temporary file of its own in patches/, through which
// the bytes are hashed and synced, then installed under the name the
// SHA-256 of those bytes gives, which must be the part's. It returns them
// as a manifest's replacement files, in their order.
func ingest(ctx context.Context, d *dataset.Dir, at, from string, parts []PatchPart) ([]seekparquet.Replacement, error) {
	src, err := dataset.OpenDir(from)
	if err != nil {
		return nil, fmt.Errorf("refresh: the patch directory: %w", err)
	}
	defer src.Close()
	st := newStaging(d, at)
	defer st.remove()

	reps := make([]seekparquet.Replacement, len(parts))
	seen := map[string]bool{}
	for i, part := range parts {
		if err := ctx.Err(); err != nil {
			return nil, err
		}
		if !isDigest(part.SHA256) || part.Path != path.Join(partDir, part.SHA256+".parquet") || seen[part.Path] {
			return nil, fmt.Errorf("%w: its part %d is not named patches/<sha256>.parquet once", ErrInvalidPatch, i)
		}
		seen[part.Path] = true
		tmp, err := st.copy(ctx, src.Source(), part.Path, part.SHA256)
		if err != nil {
			return nil, err
		}
		if reps[i], err = st.install(tmp, dataset.Part{PartInfo: dataset.PartInfo{SHA256: part.SHA256}}); err != nil {
			return nil, err
		}
	}
	return reps, nil
}

// copy writes the file at name in src into the staging's next temporary
// file, synced, and returns that file's name: refused, as ErrInvalidPatch,
// when src has no regular file there or its bytes do not have the SHA-256
// sum.
func (st *staging) copy(ctx context.Context, src seekparquet.Source, name, sum string) (string, error) {
	in, err := src.Open(ctx, name)
	if err != nil {
		return "", fmt.Errorf("%w: its part %s: %w", ErrInvalidPatch, name, err)
	}
	defer in.Close()

	out, tmp, err := st.create(name)
	if err != nil {
		return "", err
	}
	h := sha256.New()
	_, err = io.Copy(io.MultiWriter(out, h), io.NewSectionReader(in, 0, in.Size()))
	if err == nil {
		err = faults.Sync(out)
	}
	if err = errors.Join(err, out.Close()); err != nil {
		return "", fmt.Errorf("refresh: %w", err)
	}
	if got := hex.EncodeToString(h.Sum(nil)); got != sum {
		return "", fmt.Errorf("%w: its part %s holds other bytes (sha256 %s)", ErrInvalidPatch, name, got)
	}
	return tmp, nil
}
