// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package dataset

import (
	"encoding/base64"
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"os"
	"path/filepath"
	"slices"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/reader"
)

// Key is a key's exact bytes, held in a Go string and compared as unsigned
// bytes. JSON spells it in standard base64, so a key that is not UTF-8 (a
// filesystem name) survives a round trip; readers compare decoded bytes.
type Key string

// MarshalJSON writes k as a base64 JSON string.
func (k Key) MarshalJSON() ([]byte, error) {
	return json.Marshal(base64.StdEncoding.EncodeToString([]byte(k)))
}

// UnmarshalJSON reads a base64 JSON string.
func (k *Key) UnmarshalJSON(b []byte) error {
	var s string
	if err := json.Unmarshal(b, &s); err != nil {
		return err
	}
	v, err := base64.StdEncoding.DecodeString(s)
	if err != nil {
		return fmt.Errorf("key: %w", err)
	}
	*k = Key(v)
	return nil
}

// PartInfo is what is durable about a part, shared by the manifest and the
// journal's recovery records: its rows, size, SHA-256 (lowercase hex, as
// the module's part writer computes it while writing) and exact key
// bounds.
type PartInfo struct {
	Rows   int64  `json:"rows"`
	Bytes  int64  `json:"bytes"`
	MinKey Key    `json:"min_key_base64"`
	MaxKey Key    `json:"max_key_base64"`
	SHA256 string `json:"sha256"`
}

// Part is a written part at run time: its file and its PartInfo.
type Part struct {
	// Path is a local part's temporary path while unpublished, its final
	// path once published; a remote part's object name, relative to the
	// dataset root (RemotePartName).
	Path string
	// Identity is a remote part's object version (the GCS generation),
	// "" for a local part.
	Identity string
	// Columns and CreatedBy are the part's footer columns (the key first)
	// and created_by, as written: what a resume needs to reproduce it
	// (a remote part's claim receipt holds them).
	Columns   []string
	CreatedBy string
	// ObjectBytes sums the object sizes of the part's rows
	// (schema.ObjectSize), as the writer counted them; nil for a schema
	// without a size column, or a part with an object whose size is null. Neither the manifest nor the footer holds it:
	// the journal record does, and the manifest the dataset's total
	// (Manifest.CommittedObjectBytes).
	ObjectBytes *int64
	PartInfo
}

// Artifact is where one part's bytes go: the SeekParquet part writer's
// file (Write, a Sync that makes the bytes durable, Close) and the part's
// name. A local artifact is a file under the workspace; a remote one an
// upload, which Sync completes and Close aborts unless Sync succeeded.
type Artifact interface {
	Write(p []byte) (int, error)
	Sync() error
	Close() error
	// Name is the part's Path (Part.Path).
	Name() string
	// Identity is the written object's version once Sync succeeded ("" for
	// a local file).
	Identity() string
}

// SegmentPlan is a sink's cut rule for the rows still to come, as the
// order stage cuts the rest into segments with it (order.Segmenter; the
// Parquet router's Plan): a part closes after the row whose logical bytes
// (schema.LogicalBytes) bring it to Limit, or else after MaxRows rows (0:
// no row cap). Logical and Rows are the open part's so far (Open); Full:
// the open part is closed before the next row. Encoders is the encoders
// admitted now; Queue the batches a segment queues to its part.
type SegmentPlan struct {
	Limit, MaxRows int64
	Logical, Rows  int64
	Open, Full     bool
	Encoders       int
	Queue          int
}

// InvariantError is a violated dataset invariant found by the publication
// gate: nothing is published.
type InvariantError struct{ Reason string }

func (e *InvariantError) Error() string { return "dataset invariant violated: " + e.Reason }

// Check is the publication gate: dense ordinals (part i at TempPath i, at
// its final name once published early, or a remote part's object named for
// ordinal i), strictly ascending disjoint key ranges, and rows written ==
// rows routed.
func Check(parts []Part, rows int64) error {
	var n int64
	for i, p := range parts {
		if filepath.Base(p.Path) != PartName(i) {
			return &InvariantError{fmt.Sprintf("part ordinals not dense: index %d holds %s", i, p.Path)}
		}
		if p.Rows == 0 || p.MinKey > p.MaxKey {
			return &InvariantError{fmt.Sprintf("part %d: empty or inverted key range", i)}
		}
		if i > 0 && !(parts[i-1].MaxKey < p.MinKey) {
			return &InvariantError{fmt.Sprintf("parts %d and %d overlap: %q !< %q", i-1, i, parts[i-1].MaxKey, p.MinKey)}
		}
		n += p.Rows
	}
	if n != rows {
		return &InvariantError{fmt.Sprintf("row count mismatch: routed %d, written %d", rows, n)}
	}
	return nil
}

// Manifest is manifest.json, the dataset's commit record and the only file
// a reader needs to open it: a SeekParquet manifest (the version, the
// schema id, the key declaration and the ordered parts with their exact
// bounds) whose swath extension says what was listed (source, scope), how
// much of it (coverage) and when it was published. Each part carries its
// SHA-256 (the manifest's standard sha256 member).
//
// The fields are flat in Go; the JSON is the module's
// (seekparquet.MarshalManifest, ParseManifest), with swath's fields under
// extensions.swath, whose version is reader.MetadataVersion. UnmarshalJSON
// reads that form.
type Manifest struct {
	Format        string // seekparquet.Format
	FormatVersion int    // seekparquet.FormatVersion
	DraftRevision int    // seekparquet.DraftRevision
	SchemaID      string
	Key           seekparquet.Key // KeyColumn
	// MetadataVersion is extensions.swath.version as read (0 for a
	// manifest without the extension); MarshalJSON always writes
	// reader.MetadataVersion.
	MetadataVersion int
	// PartialRefresh reports that the manifest, a later snapshot a refresh
	// wrote (reader.PartialMetadataVersion), holds a refreshed range whose
	// read could not read some of its entries (reader.RefreshedRange
	// .Partial): its rows are partial whatever Coverage, the listing's,
	// says. MarshalJSON writes no refreshed range.
	PartialRefresh bool
	PublishedAt    time.Time
	Source         Source
	Scope          Scope
	Coverage       Coverage
	// Collected is extensions.swath.collected: the metadata tier and the
	// optional columns the listing asked for.
	Collected Collected
	// CommittedObjectBytes is extensions.swath.committed_object_bytes: the
	// object sizes of every row of the dataset summed (schema.ObjectSize),
	// nil when unknown (a schema without a size column, an object whose
	// size is null) and never 0 for unknown.
	CommittedObjectBytes *int64
	// Filesystem is extensions.swath.filesystem: the space of the
	// filesystem that holds a local source's root; nil when not measured.
	Filesystem *FilesystemSpace
	// RootDirectory is extensions.swath.root_directory: the facts of a
	// local source's root directory itself; nil when not read.
	RootDirectory *RootDirectory
	// WrittenBy is extensions.swath.written_by: the build that wrote the
	// manifest; zero for a manifest written before builds recorded it.
	WrittenBy buildinfo.Build
	// Origin is extensions.swath.origin: what a dataset that no listing
	// made was made from (swath import: the inventory report), a JSON
	// object; nil for a listing's dataset, and the member is left out.
	Origin json.RawMessage
	// SourceTime is extensions.swath.source_time: the time the rows of a
	// dataset no listing made describe; nil for a listing's dataset and
	// when unknown, and the member is left out.
	SourceTime *SourceTime
	Parts      []ManifestPart // in key order; part i is data/part-%05d.parquet
}

// Totals is a committed dataset's account, from its manifest: its rows and
// part bytes (the entries' rows and each file's bytes once, however many
// entries select rows of it), and its object bytes (nil: unknown).
type Totals struct {
	Rows, Bytes          int64
	CommittedObjectBytes *int64
}

// Totals sums m's parts.
func (m *Manifest) Totals() Totals {
	t := Totals{CommittedObjectBytes: m.CommittedObjectBytes}
	for _, p := range m.Parts {
		t.Rows += p.Rows
	}
	for _, f := range (seekparquet.Manifest{Parts: m.entries()}).Files() {
		t.Bytes += f.Bytes
	}
	return t
}

// entries are m's parts as the module's manifest entries, each naming the
// whole of its file: a part's Rows are its file's.
func (m *Manifest) entries() []seekparquet.PartEntry {
	out := make([]seekparquet.PartEntry, len(m.Parts))
	for i, p := range m.Parts {
		out[i] = seekparquet.PartEntry{
			File:   seekparquet.PartFile{Path: p.Path, Rows: p.Rows, Bytes: p.Bytes, SHA256: p.SHA256},
			Rows:   p.Rows,
			MinKey: []byte(p.MinKey),
			MaxKey: []byte(p.MaxKey),
		}
	}
	return out
}

// ObjectBytes is the object bytes of the dataset parts make: the parts'
// sum when every one has its count, nil when one lacks it. A dataset of no
// part holds 0 bytes of objects when its schema has a size column (sized),
// and nil otherwise. A sum no int64 holds is ErrObjectBytesLimit.
func ObjectBytes(parts []Part, sized bool) (*int64, error) {
	if len(parts) == 0 && !sized {
		return nil, nil
	}
	var n int64
	for _, p := range parts {
		if p.ObjectBytes == nil {
			return nil, nil
		}
		var err error
		if n, err = AddObjectBytes(n, *p.ObjectBytes); err != nil {
			return nil, err
		}
	}
	return &n, nil
}

// AddObjectBytes is sum with an object's or a part's bytes n added, or
// ErrObjectBytesLimit when they pass an int64: every sum that becomes a
// dataset's object bytes is made with it.
func AddObjectBytes(sum, n int64) (int64, error) {
	if n > 0 && sum > math.MaxInt64-n {
		return 0, ErrObjectBytesLimit
	}
	return sum + n, nil
}

// ErrObjectBytesLimit: the dataset's object bytes are 2^63 or more, which
// its manifest cannot state. As ErrPartLimit, a resume would reach it
// again over the parts it retains: the run is not resumable (exit 1, class
// fatal, cause object_bytes_limit).
var ErrObjectBytesLimit error = objectBytesLimit{}

type objectBytesLimit struct{}

func (objectBytesLimit) Error() string {
	return fmt.Sprintf("the files hold more than %d bytes", int64(math.MaxInt64))
}

// Class names the failure for the run's outcome (its cause).
func (objectBytesLimit) Class() string { return "object_bytes_limit" }

// Unresumable reports that a resume would stop the same way.
func (objectBytesLimit) Unresumable() bool { return true }

// swathExtension is extensions.swath.
type swathExtension struct {
	Version              int              `json:"version"`
	PublishedAt          jsontime.Time    `json:"published_at"`
	Source               Source           `json:"source"`
	Scope                Scope            `json:"scope"`
	Coverage             Coverage         `json:"coverage"`
	Collected            Collected        `json:"collected"`
	CommittedObjectBytes *int64           `json:"committed_object_bytes,omitempty"`
	Filesystem           *FilesystemSpace `json:"filesystem,omitempty"`
	RootDirectory        *RootDirectory   `json:"root_directory,omitempty"`
	WrittenBy            buildinfo.Build  `json:"written_by,omitzero"`
	Origin               json.RawMessage  `json:"origin,omitempty"`
	SourceTime           *SourceTime      `json:"source_time,omitempty"`
}

// MarshalJSON writes m in the SeekParquet form.
func (m Manifest) MarshalJSON() ([]byte, error) {
	x := swathExtension{Version: reader.MetadataVersion, PublishedAt: jsontime.Of(m.PublishedAt), Source: m.Source, Scope: m.Scope, Coverage: m.Coverage,
		Collected: m.Collected, CommittedObjectBytes: m.CommittedObjectBytes, Filesystem: m.Filesystem, RootDirectory: m.RootDirectory, WrittenBy: m.WrittenBy, Origin: m.Origin, SourceTime: m.SourceTime}
	if x.Collected.Columns == nil {
		x.Collected.Columns = []string{}
	}
	sm := seekparquet.Manifest{Key: m.Key, SchemaID: m.SchemaID, Parts: m.entries(),
		Version: seekparquet.Version{FormatVersion: int64(m.FormatVersion), DraftRevision: int64(m.DraftRevision)}}
	ext, err := json.Marshal(map[string]swathExtension{Extension: x})
	if err != nil {
		return nil, err
	}
	sm.Extensions = ext
	return seekparquet.MarshalManifest(sm)
}

// EncodeManifest is m as publication writes it (EncodeJSON), refused when
// it is past ManifestLimits (ErrManifestTooLarge). Places its coverage
// lists that the manifest's reader would refuse (Manifest.UnmarshalJSON)
// are dropped for unread_truncated: a listing never publishes a dataset
// it cannot reopen for the places it recorded. One the reader still
// refuses without them is refused, as it would be with none.
func EncodeManifest(m Manifest) ([]byte, error) {
	b, err := EncodeJSON(m)
	if err == nil && m.Coverage.Unread != nil && new(Manifest).UnmarshalJSON(b) != nil {
		m.Coverage.Unread, m.Coverage.UnreadTruncated = nil, true
		if b, err = EncodeJSON(m); err == nil {
			if rerr := new(Manifest).UnmarshalJSON(b); rerr != nil && int64(len(b)) <= ManifestLimits.ManifestBytes {
				return nil, fmt.Errorf("the dataset's manifest would not read back: %w", rerr)
			}
		}
	}
	if err == nil && int64(len(b)) > ManifestLimits.ManifestBytes {
		return nil, fmt.Errorf("%w: %d parts make %d bytes, more than the %d its readers accept (their boundary keys are long)",
			ErrManifestTooLarge, len(m.Parts), len(b), ManifestLimits.ManifestBytes)
	}
	return b, err
}

// ErrManifestTooLarge: a manifest past ManifestLimits, which publication
// refuses rather than write a dataset its readers refuse. Only a local
// tree's keys, longer than reader.ManifestKeyBytes, reach it within
// MaxParts. As ErrPartLimit, a resume would reach it again: the run is not
// resumable (exit 1, class fatal, cause manifest_limit).
var ErrManifestTooLarge = errors.New("the dataset's manifest is past its limit")

// UnmarshalJSON reads a SeekParquet manifest as the module parses it
// (strictly, its version one this build reads, within ManifestLimits),
// with extensions.swath, when present, at version reader.MetadataVersion,
// or reader.PartialMetadataVersion for a snapshot with a partial refreshed
// range (PartialRefresh), the extension read as reader.ParseMetadata reads
// it.
// Any other manifest, the swath-dataset format 2 of builds from 2026-11-05
// to 2026-11-08 included, is refused.
func (m *Manifest) UnmarshalJSON(b []byte) error {
	sm, err := seekparquet.ParseManifest(b, ManifestLimits)
	if err != nil {
		return err
	}
	var x swathExtension
	if raw, ok := sm.Extension(Extension); ok {
		if err := json.Unmarshal(raw, &x); err != nil {
			return fmt.Errorf("manifest: extensions.%s: %w", Extension, err)
		}
		if x.Version != reader.MetadataVersion && x.Version != reader.PartialMetadataVersion {
			return fmt.Errorf("manifest: unsupported swath metadata version %d (this build reads %d and %d)", x.Version, reader.MetadataVersion, reader.PartialMetadataVersion)
		}
	}
	rm, err := reader.ParseMetadata(seekparquet.Metadata{Key: sm.Key, Version: sm.Version, SchemaID: sm.SchemaID, Parts: sm.Parts, Extensions: sm.Extensions, Manifest: b})
	if err != nil {
		return fmt.Errorf("manifest: %w", err)
	}
	partial := slices.ContainsFunc(rm.RefreshedRanges, func(r reader.RefreshedRange) bool { return r.Partial() })
	*m = Manifest{Format: seekparquet.Format, FormatVersion: int(sm.Version.FormatVersion), DraftRevision: int(sm.Version.DraftRevision), SchemaID: sm.SchemaID,
		Key: sm.Key, MetadataVersion: x.Version, PublishedAt: x.PublishedAt.Time, Source: x.Source, Scope: x.Scope, Coverage: x.Coverage, Collected: x.Collected,
		CommittedObjectBytes: x.CommittedObjectBytes,
		Filesystem:           x.Filesystem, RootDirectory: x.RootDirectory, WrittenBy: x.WrittenBy, Origin: x.Origin, SourceTime: x.SourceTime, PartialRefresh: partial, Parts: make([]ManifestPart, len(sm.Parts))}
	for i, p := range sm.Parts {
		m.Parts[i] = ManifestPart{Path: p.File.Path, PartInfo: PartInfo{Rows: p.Rows, Bytes: p.File.Bytes, MinKey: Key(p.MinKey), MaxKey: Key(p.MaxKey), SHA256: p.File.SHA256}}
	}
	return nil
}

// Current reports whether m is in the format this build writes.
func (m *Manifest) Current() bool {
	return m.Format == seekparquet.Format && m.FormatVersion == int(seekparquet.FormatVersion) && m.DraftRevision == int(seekparquet.DraftRevision)
}

// SourceTime is the time a dataset no listing made describes
// (reader.SourceTime).
type SourceTime struct {
	Basis reader.SourceTimeBasis `json:"basis"`
	At    jsontime.Time          `json:"at"`
}

// Source is what was listed.
type Source struct {
	Kind      string `json:"kind"`                // "s3", "gcs", "azure", "vercel", "local", "hdfs", "external"
	URI       string `json:"uri"`                 // s3://bucket/prefix, or the absolute root path
	Container string `json:"container,omitempty"` // the bucket
	// Namespace is the storage account's, for "azure" alone, and absent
	// when the account did not tell.
	Namespace string `json:"namespace,omitempty"`
}

// Scope is the part of the source the listing was asked for.
type Scope struct {
	Kind   string `json:"kind"`             // "whole" (the bucket, the tree) or "prefix"
	Prefix string `json:"prefix,omitempty"` // with "prefix"
}

// Coverage is how much of the scope the dataset holds. Complete says
// nothing is missing: the listing reached the end of its scope and read
// every entry. Filters do not make it partial: it is complete for its
// filters, which it records; exclusions name what the listing left out by
// design (an output directory inside a listed tree). A listing is not a
// point-in-time snapshot: entries that changed while it ran may or may not
// be in it.
type Coverage struct {
	Complete   bool   `json:"complete"`    // the listing reached the end of the scope, and unreadable is 0
	StopReason string `json:"stop_reason"` // "end_of_scope" (the end of the scope reached), or why it stopped early
	Unreadable int64  `json:"unreadable"`  // entries missing because they could not be read
	// VanishedDirs is local only, including zero; absent in older datasets.
	// It counts directories or entries of unknown type gone during the walk,
	// which do not make coverage incomplete.
	VanishedDirs *int64   `json:"vanished_dirs,omitempty"`
	Exclusions   []string `json:"exclusions"`

	// OwnOutputExclusions names the run's own output directories by listing key.
	OwnOutputExclusions []string `json:"own_output_exclusions,omitempty"`

	Filters []reader.Filter `json:"filters"`
	// ListingStartedAt and ListingFinishedAt bound a listing; a dataset
	// that no listing made (an imported inventory) has neither, and the
	// members are left out rather than written as a time nothing happened
	// at.
	ListingStartedAt  jsontime.Time `json:"listing_started_at,omitzero"`
	ListingFinishedAt jsontime.Time `json:"listing_finished_at,omitzero"`

	// Consistency is what the source of a dataset no listing made promises
	// of its rows (reader.ConsistencyEventual); "" for a listing.
	Consistency reader.Consistency `json:"consistency,omitempty"`

	// Unread are the places the listing could not read and went on past,
	// in key order, when it located each entry Unreadable counts within
	// the bound (reader.Coverage.Unread); UnreadTruncated says it handed
	// on places it does not record. Neither, for a listing that handed on
	// none.
	Unread          []reader.Unread `json:"unread,omitempty"`
	UnreadTruncated bool            `json:"unread_truncated,omitempty"`
	// UnreadRecorded says the listing recorded its places as above, none
	// included (reader.Coverage.UnreadRecorded).
	UnreadRecorded bool `json:"unread_recorded,omitempty"`
}

// Collected is what a listing read beyond its schema's columns that every
// row carries: its metadata tier ("names", "stat", "statx" or "links"; "" for a
// source without tiers, and the member is left out) and the optional
// columns it asked for, in schema order.
type Collected struct {
	Metadata string   `json:"metadata,omitempty"`
	Columns  []string `json:"columns"`
}

// FilesystemSpace is the space of the filesystem that holds a local
// source's root, as its operating system reported it when the listing
// ended. Free may exceed total on Windows, where a quota bounds the total
// and the available bytes but not the free bytes.
type FilesystemSpace struct {
	TotalBytes     int64         `json:"total_bytes"`
	FreeBytes      int64         `json:"free_bytes"`
	AvailableBytes int64         `json:"available_bytes"`
	MeasuredAt     jsontime.Time `json:"measured_at"`
}

// RootDirectory is the facts of a local source's root directory itself,
// read from the directory the listing held when it ended: its device (as
// the dev column) and its own allocation (as allocated_bytes; the dataset
// has no row for its root). Each is nil, and left out, when unknown; a
// known 0 is written.
type RootDirectory struct {
	Dev            *uint64 `json:"dev,omitempty"`
	AllocatedBytes *int64  `json:"allocated_bytes,omitempty"`
}

// ManifestPart is one part in the manifest: its path, relative to the
// dataset root, and its PartInfo (keys exact, never truncated, base64).
type ManifestPart struct {
	Path string `json:"path"`
	PartInfo
}

// Meta is what Publish needs beyond the parts.
type Meta struct {
	SchemaID string
	// Groups: the schema's keys repeat (schema.Info.Groups); the manifest
	// declares them not unique, as the footers do.
	Groups    bool
	Source    Source
	Scope     Scope
	Coverage  Coverage
	Collected Collected
	// CommittedObjectBytes is the dataset's object bytes (ObjectBytes;
	// nil: unknown, and the manifest leaves the member out).
	CommittedObjectBytes *int64
	// Filesystem is the local root's filesystem space (nil: not measured,
	// and the manifest leaves the member out).
	Filesystem *FilesystemSpace
	// RootDirectory is the local root directory's own facts (nil: none
	// read, and the manifest leaves the member out).
	RootDirectory *RootDirectory
	// Origin is the manifest's extensions.swath.origin (Manifest.Origin).
	Origin json.RawMessage
	// SourceTime is the manifest's extensions.swath.source_time
	// (Manifest.SourceTime).
	SourceTime *SourceTime
}

// ReportError is a run report that could not be written after the dataset
// was committed: the dataset stands.
type ReportError struct{ Err error }

func (e *ReportError) Error() string { return "dataset committed; run report: " + e.Err.Error() }
func (e *ReportError) Unwrap() error { return e.Err }

// WriteReport writes the run report (ReportName) beside a committed
// dataset. A failure is a *ReportError: the dataset stands.
func WriteReport(out string, v any) error {
	if err := faults.At("run-report"); err != nil { // tests: a run blocked while it reports
		return &ReportError{err}
	}
	if err := writeJSON(out, ReportName, v); err != nil {
		return &ReportError{err}
	}
	return nil
}

// Publish commits parts (already gated): each part not yet published is
// renamed into data/, data/ is synced, and manifest.json is installed by an
// atomic rename and a directory sync. That installation is the commit; the
// run report follows (WriteReport). commit, if set, runs the installation
// (install) as the caller's commit step: the caller accounts the commit in
// the same step, or refuses it (an error without calling install).
func Publish(out string, meta Meta, parts []Part, commit func(install func() error) error) error {
	data := filepath.Join(out, DataDir)
	for i, p := range parts {
		if final := filepath.Join(data, PartName(i)); p.Path != final {
			if err := renameFile(p.Path, final); err != nil {
				return fmt.Errorf("publish part %d: %w", i, err)
			}
		}
	}
	m := newManifest(meta, parts, func(i int, _ Part) string { return DataDir + "/" + PartName(i) })
	if err := syncDir(data); err != nil {
		return fmt.Errorf("sync data directory: %w", err)
	}
	if err := faults.At("published"); err != nil {
		return err
	}
	m.PublishedAt = time.Now().UTC()
	install := func() error {
		b, err := EncodeManifest(m)
		if err != nil {
			return err
		}
		return Replace(filepath.Join(out, ManifestName), b, Durable)
	}
	if commit == nil {
		commit = func(install func() error) error { return install() }
	}
	if err := commit(install); err != nil {
		return err
	}
	return faults.At("manifest")
}

// Committed reports whether out holds a committed dataset (its
// manifest), or is the work directory of a remote dataset committed (a
// commit marker, RemoteCommitName, that parses as one).
func Committed(out string) bool {
	if fi, err := os.Stat(filepath.Join(out, ManifestName)); err == nil && fi.Mode().IsRegular() {
		return true
	}
	_, err := markerAt(out)
	return err == nil
}

func writeJSON(dir, name string, v any) error {
	return ReplaceJSON(filepath.Join(dir, name), v, Durable)
}

// SyncDir fsyncs a directory, making the entries created or renamed in it
// durable (on Windows, FlushFileBuffers on the directory).
func SyncDir(dir string) error { return syncDir(dir) }

// DirSyncEnforced is false only in tests, to refuse as CheckDirSync does on
// a filesystem that cannot sync directories.
var DirSyncEnforced = true

// CheckDirSync returns why the entries of a directory at out cannot be made
// durable (nil when they can), probing the nearest existing directory on
// out's path once: on Windows a filesystem may refuse a directory's flush.
func CheckDirSync(out string) error {
	if !DirSyncEnforced {
		return errors.New("directory syncs are off")
	}
	dir, err := filepath.Abs(out)
	if err != nil {
		return err
	}
	for {
		if fi, err := os.Stat(dir); err == nil && fi.IsDir() {
			return probeDirSync(dir)
		}
		parent := filepath.Dir(dir)
		if parent == dir {
			return nil
		}
		dir = parent
	}
}

// PublishPart renames one closed part to its final name and syncs the data
// directory: the early publication of a journaled run, after the part's
// journal record is durable. It returns the part with its final path.
func PublishPart(out string, ordinal int, p Part) (Part, error) {
	return PublishPartWith(renameFile, out, ordinal, p)
}

// PublishPartWith is PublishPart renaming with rename (one relative to the
// directory the caller locked, so a replaced pathname is never renamed
// into).
func PublishPartWith(rename func(old, new string) error, out string, ordinal int, p Part) (Part, error) {
	return publishPart(rename, func() error { return syncDir(filepath.Join(out, DataDir)) }, out, ordinal, p)
}

// PublishPartIn is PublishPart through r, the root of out: the rename and
// the data directory's sync are relative to it (resume recovery).
func PublishPartIn(r *os.Root, out string, ordinal int, p Part) (Part, error) {
	rename := func(old, new string) error {
		o, err1 := filepath.Rel(out, old)
		n, err2 := filepath.Rel(out, new)
		if err := errors.Join(err1, err2); err != nil {
			return err
		}
		return r.Rename(o, n)
	}
	return publishPart(rename, func() error { return SyncDirIn(r, DataDir) }, out, ordinal, p)
}

// publishPart renames p to part ordinal's final name and syncs the data
// directory (sync), with the fault points between.
func publishPart(rename func(old, new string) error, sync func() error, out string, ordinal int, p Part) (Part, error) {
	final := filepath.Join(out, DataDir, PartName(ordinal))
	if err := faults.At("rename"); err != nil {
		return p, err
	}
	if err := rename(p.Path, final); err != nil {
		return p, fmt.Errorf("publish part %d: %w", ordinal, err)
	}
	if err := faults.At("renamed-unsynced"); err != nil { // between the rename and its directory sync
		return p, err
	}
	if err := sync(); err != nil {
		return p, fmt.Errorf("sync data directory: %w", err)
	}
	p.Path = final
	return p, nil
}
