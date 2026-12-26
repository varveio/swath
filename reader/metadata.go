// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"bytes"
	"encoding/json"
	"errors"
	"fmt"
	"slices"
	"strconv"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"
)

// Extension is the manifest's extensions namespace swath writes.
const Extension = "swath"

// MetadataVersion is the version of extensions.swath's own contract that
// swath writes (its "version" member) for a listing, and for a refreshed
// snapshot whose refreshed ranges are all complete reads. ParseMetadata
// reads it and PartialMetadataVersion. A change to a schema's rows takes a
// new schema id instead.
const MetadataVersion = 1

// PartialMetadataVersion is the version swath writes for a refreshed
// snapshot that holds a partial refreshed range (RefreshedRange.Partial),
// so that a reader of version 1 alone, which takes every refreshed range
// for a complete read, refuses it.
const PartialMetadataVersion = 2

// Metadata is a dataset's manifest: the module's view of it, and what
// swath records under extensions.swath. Every member of the extension is
// a pointer (a slice: nil) that is nil when the manifest does not have it,
// so a missing member is never read as false, zero or empty. The members
// record how the listing ran; what an application does with a partial,
// filtered or unpublished listing is its own decision.
type Metadata struct {
	// Manifest is the manifest as the SeekParquet module read it.
	Manifest seekparquet.Metadata
	// SchemaID is Manifest.SchemaID.
	SchemaID SchemaID
	// Swath reports whether the manifest has extensions.swath. Without it
	// every member below is nil.
	Swath bool
	// Version is extensions.swath.version: MetadataVersion or
	// PartialMetadataVersion; 0 without the extension.
	Version     int
	PublishedAt *time.Time
	Source      *SourceInfo
	Scope       *Scope
	Coverage    *Coverage
	// Collected is extensions.swath.collected.
	Collected *Collected
	// CommittedObjectBytes is extensions.swath.committed_object_bytes: the
	// dataset's object sizes summed (every row's size column, a local
	// tree's files only), as its writers counted them. Nil when the
	// manifest does not state it (a schema without a size column, a
	// listing that did not read every object's size: --metadata names):
	// never read as 0, which is a real total.
	CommittedObjectBytes *int64
	// Filesystem is extensions.swath.filesystem: the space of the
	// filesystem that holds a local source's root, as its operating system
	// reported it when the listing ended. Nil for a remote source, and when
	// the listing did not measure it (a platform without a measurement, a
	// failed call, a filesystem that reports no size).
	Filesystem *FilesystemSpace
	// RootDirectory is extensions.swath.root_directory: the facts of a
	// local source's root directory itself, which the dataset has no row
	// for, read from the directory the listing held. Nil for a remote
	// source, a root listed by its path, a manifest written before
	// listings recorded it, and when no fact could be read.
	RootDirectory *RootDirectory `json:",omitempty"`
	// WrittenBy is extensions.swath.written_by: the swath build that wrote
	// the manifest. Nil for a manifest written before builds recorded it.
	WrittenBy *WrittenBy
	// RefreshedRanges is extensions.swath.refreshed_ranges: the key ranges
	// a program listed again after the listing and replaced in this
	// snapshot of the dataset, in key order and not overlapping, each with
	// the window of its own read. A range is the claim, its rows or their
	// absence: one with no rows proves its keys absent at that time, but
	// for those an unread place it records leaves out (Unread.Covers), and
	// every key of a range that is UnreadTruncated. Nil when the manifest
	// has none.
	RefreshedRanges []RefreshedRange
	// Origin is extensions.swath.origin, as written: what a dataset no
	// listing made was converted from. Its members depend on its kind
	// (OriginKind; docs/format/swath-metadata.md). Nil for a listing, and when the member is null.
	Origin json.RawMessage
	// SourceTime is extensions.swath.source_time: the time the rows of a
	// dataset no listing made describe, as its source states it. Nil for a
	// listing, whose Coverage has its times, and when the time is unknown.
	SourceTime *SourceTime
	// InitialManifestSHA256 is extensions.swath.initial_manifest_sha256:
	// the lowercase hex SHA-256 of the bytes of the dataset's manifest.json,
	// the listing as first written, which every later snapshot carries
	// forward (OpenSnapshot). Nil for manifest.json itself, which
	// OpenSnapshot refuses when it has this or RefreshedRanges.
	InitialManifestSHA256 *string
}

// SourceTime is the time a dataset no listing made describes. It is not
// when Swath read anything, so it is never a listing's time.
type SourceTime struct {
	// Basis says who states At: SourceTimeReport, SourceTimeStated or a
	// basis this reader does not know. Nil when the manifest does not say.
	Basis *SourceTimeBasis `json:"basis"`
	// At is the time stated; nil when the manifest does not state it, as
	// for a source that gives no single time.
	At *time.Time `json:"at"`
}

// SourceTimeBasis says who states a SourceTime. A reader takes a basis it
// does not know for a stated time.
type SourceTimeBasis string

// SourceTimeReport is the basis of a time the store's own report states,
// such as the creation time of an S3 Inventory report.
const SourceTimeReport SourceTimeBasis = "report"

// SourceTimeStated is the basis of a time the person who imported a listing
// stated, which nothing Swath read confirms (swath import listing).
const SourceTimeStated SourceTimeBasis = "stated"

// Consistency is what the source of a dataset no listing made promises of
// its rows. A reader takes a value it does not know for
// ConsistencyEventual.
type Consistency string

// ConsistencyEventual is the Coverage.Consistency of a report that its
// store does not promise is current: it can lack recent writes and still
// hold recently deleted objects, so a key's absence from it does not prove
// that the object was absent at the report's time.
const ConsistencyEventual Consistency = "eventual"

// RefreshedRange is one key range of a dataset that a program listed
// again: the keys from StartKey, included, to EndKey, excluded, compared
// as bytes, and the window of that read. Its keys and times are present in
// a manifest ParseMetadata accepts.
//
// A range is a complete read unless it is Partial: its read went on past
// places it could not read, or directories on another device it did not
// enter (UnreadOtherDevice). Then Unread names each of them, or, past the
// bound a writer keeps to, UnreadTruncated says that the range holds such
// places whose keys were not recorded. A recorded place leaves out what
// lies at or under its key (Unread.Covers), for the keys of this range
// only: a later read that restated part of the range proves its own keys.
type RefreshedRange struct {
	StartKey          []byte    `json:"start_key_base64"`
	EndKey            []byte    `json:"end_key_base64"`
	ListingStartedAt  time.Time `json:"listing_started_at"`
	ListingFinishedAt time.Time `json:"listing_finished_at"`
	// Unread are the places the range's read could not read, in key
	// order: nil for a complete read, and when UnreadTruncated.
	Unread []Unread `json:"unread,omitempty"`
	// UnreadTruncated says that the read could not read places of the
	// range that were too many to record: any key of the range may be
	// missing.
	UnreadTruncated bool `json:"unread_truncated,omitempty"`
	// Unreadable counts the range's places that could not be read, beside
	// UnreadTruncated, which does not record them (directories on another
	// device are not among them); nil when not known, as on what a later
	// refresh left of such a range, unless the count was 0, which each
	// piece keeps.
	Unreadable *int64 `json:"unreadable,omitempty"`
}

// Partial reports whether the range's read did not read some of its keys:
// it records a place, or places it did not record.
func (r *RefreshedRange) Partial() bool {
	return len(r.Unread) > 0 || r.UnreadTruncated
}

// Unread is a place a refreshed range's read could not read, as a live
// walk hands one on (listing.Unread): the key of a directory it could not
// open or finish reading, or of an entry it could not stat, and why; or
// of a directory on another device it did not enter (UnreadOtherDevice),
// which was not unreadable and leaves out what is under it all the same.
type Unread struct {
	Key    []byte       `json:"key_base64"`
	Reason UnreadReason `json:"reason"`
}

// UnreadReason is why a place was not read: one of the UnreadReason
// constants, each one of package listing's error classes. A reader takes
// a reason it does not know for one of no class.
type UnreadReason string

// The reasons a place is not read, and the error class of package listing
// each stands for.
const (
	// UnreadPermissionDenied: access refused (EACCES, EPERM): ErrAuth.
	UnreadPermissionDenied UnreadReason = "permission_denied"
	// UnreadIOError: an I/O error, or the place changed while it was
	// read: ErrUnavailable.
	UnreadIOError UnreadReason = "io_error"
	// UnreadNotDirectory: a symbolic link, never followed, found where a
	// directory was opened: ErrNotDirectory.
	UnreadNotDirectory UnreadReason = "not_directory"
	// UnreadUnsupported: a name the system refuses as too long, or a
	// directory too large to read: ErrUnsupported.
	UnreadUnsupported UnreadReason = "unsupported"
	// UnreadOtherDevice: a directory on another device or volume than the
	// root's (a nested mount), which the read listed and did not enter, as
	// a listing of one filesystem does: ErrOtherDevice. It was not
	// unreadable, but the range proves nothing under it.
	UnreadOtherDevice UnreadReason = "other_device"
	// UnreadOther: a cause of no class.
	UnreadOther UnreadReason = "other"
)

// Covers reports whether the place u leaves out the key k: k is u's key,
// or lies under it. On a local tree (local), a key ending in "/" is a
// directory's: its name without the "/" and every key under it are
// covered, and an entry's key "a/f" covers "a/f/" and what is under it
// too, since the entry not read may be a directory; "a/f" never covers
// "a/fg". On an object store every key that begins with u's is covered.
func (u Unread) Covers(k []byte, local bool) bool {
	if !local || len(u.Key) == 0 {
		return bytes.HasPrefix(k, u.Key)
	}
	dir := u.Key
	if dir[len(dir)-1] != '/' {
		dir = append(bytes.Clone(dir), '/')
	}
	return bytes.Equal(k, dir[:len(dir)-1]) || bytes.HasPrefix(k, dir)
}

// coversAny reports whether u leaves out a key of [start, end) (Covers):
// a range records only places that leave out some of its keys, an
// ancestor of a range clipped below it among them.
func (u Unread) coversAny(start, end []byte, local bool) bool {
	// The keys that begin with p lie in [start, end) unless they all lie
	// before start, or p itself at or past end.
	prefixMeets := func(p []byte) bool {
		return (end == nil || bytes.Compare(p, end) < 0) && (bytes.Compare(start, p) <= 0 || bytes.HasPrefix(start, p))
	}
	if !local {
		return prefixMeets(u.Key)
	}
	dir := bytes.TrimSuffix(u.Key, []byte("/"))
	if bytes.Compare(start, dir) <= 0 && (end == nil || bytes.Compare(dir, end) < 0) {
		return true
	}
	return prefixMeets(append(bytes.Clone(dir), '/'))
}

// WrittenBy is the build that wrote a manifest: the tool (swath), its
// version (a release's X.Y.Z or X.Y.Z-rc.N; for a build from source,
// devel or a Go pseudo-version) and the VCS revision it was built from
// ("-dirty" when modified; nil when the build did not know it).
type WrittenBy struct {
	Tool     *string `json:"tool"`
	Version  *string `json:"version"`
	Revision *string `json:"revision"`
}

// FilesystemSpace is a filesystem's space as its operating system reported
// it: what the filesystem says of itself, not a physical disk's capacity
// or a promise of writable bytes. Volumes that share a pool (an APFS
// container, a ZFS pool) each report the pool's free space, so it is not
// summed across datasets; nor is the dataset's size total minus free (the
// listing's scope, hard links, shared blocks, snapshots and the
// filesystem's own overhead all differ).
type FilesystemSpace struct {
	// TotalBytes is the filesystem's size; on Windows, within the caller's
	// quota.
	TotalBytes *int64 `json:"total_bytes"`
	// FreeBytes is its free space, including space reserved for the
	// superuser; on Windows, the volume's, which can exceed a quota's
	// TotalBytes.
	FreeBytes *int64 `json:"free_bytes"`
	// AvailableBytes is the free space an unprivileged writer may use; on
	// Windows, within the caller's quota.
	AvailableBytes *int64     `json:"available_bytes"`
	MeasuredAt     *time.Time `json:"measured_at"`
}

// RootDirectory is a local source's root directory's own facts, as the
// listing read them from the directory it held. Each is nil when unknown.
type RootDirectory struct {
	// Dev is its device, as the dev column states an entry's.
	Dev *uint64 `json:"dev"`
	// AllocatedBytes is the directory's own allocation, as the
	// allocated_bytes column states an entry's; 0 is a real value.
	AllocatedBytes *int64 `json:"allocated_bytes"`
}

// SourceInfo is what was listed.
type SourceInfo struct {
	Kind      *string `json:"kind"`      // "s3", "gcs", "azure", "vercel", "local", "hdfs", "external"
	URI       *string `json:"uri"`       // s3://bucket/prefix, gs://…, az://account/container/…, or the absolute root path
	Container *string `json:"container"` // the bucket or container name; absent for a filesystem
	// Namespace is the namespace of the Azure storage account listed, "flat"
	// or "hierarchical". Nil for any other source, when the account did not
	// tell the listing, and in a manifest written before listings recorded
	// it: never read as flat.
	Namespace *string `json:"namespace,omitempty"`
}

// Scope is the part of the source the listing was asked for.
type Scope struct {
	Kind   *string `json:"kind"`   // "whole" or "prefix"
	Prefix *string `json:"prefix"` // with "prefix"
}

// Coverage records how much of the scope the listing reached: whether it is
// complete (nothing missing: the end of the scope reached and no entry
// unreadable), why it stopped, how many entries it could not read, and the
// filters that limited it (a filesystem listing kept to one filesystem records
// one_file_system). Exclusions name what the listing left out by design
// (an output directory inside a listed tree). A listing is not a
// point-in-time snapshot: entries that changed while it ran may or may
// not be in it.
type Coverage struct {
	Complete   *bool   `json:"complete"`
	StopReason *string `json:"stop_reason"`
	Unreadable *int64  `json:"unreadable"`
	// VanishedDirs counts local directories or entries of unknown type gone
	// during the walk; nil means unknown, including older datasets.
	VanishedDirs *int64   `json:"vanished_dirs,omitempty"`
	Exclusions   []string `json:"exclusions"`

	// OwnOutputExclusions names the run's own output directories by listing key.
	OwnOutputExclusions []string `json:"own_output_exclusions,omitempty"`

	Filters           []Filter   `json:"filters"`
	ListingStartedAt  *time.Time `json:"listing_started_at"`
	ListingFinishedAt *time.Time `json:"listing_finished_at"`

	// Consistency is what the source of a dataset no listing made promises
	// of its rows: ConsistencyEventual, or a value this reader does not
	// know. Nil for a listing, and when it is unknown. Complete does not
	// speak of it: a complete report can still lag. Take nil beside a
	// Metadata.Origin for ConsistencyEventual.
	Consistency *Consistency `json:"consistency,omitempty"`

	// Unread are the places the listing could not read and went on past
	// (coverage.unread), as a partial refreshed range records its own
	// (RefreshedRange.Unread), directories on another device it did not
	// enter among them, in key order: each entry Unreadable counts is at
	// or under one of them, so the listing proves the rest of its scope
	// as a complete listing would. Nil when the manifest records none: a
	// listing written before listings recorded them, one of a source that
	// does not locate them, one with nothing unread, and one with
	// UnreadTruncated.
	Unread []Unread `json:"unread,omitempty"`
	// UnreadTruncated says that the listing could not read places it did
	// not record: too many (1,000, or a byte budget), or not each of the
	// entries Unreadable counts. Its unreadable entries are then located by
	// their count alone, as in a listing that records no places. It holds
	// whatever later snapshots restate; a refreshed range proves its own
	// keys (RefreshedRange).
	UnreadTruncated bool `json:"unread_truncated,omitempty"`
	// UnreadRecorded says the listing records its places as above: each,
	// directories on another device included, in Unread, or that there
	// were places it does not record (UnreadTruncated); with neither,
	// there were none. A listing written before listings recorded them
	// does not say so, and may have left out nested mounts it recorded no
	// place for (one_file_system) with nothing unreadable: Located is
	// false for it.
	UnreadRecorded bool `json:"unread_recorded,omitempty"`
}

// Located reports whether the listing records the place of each entry of
// its scope it does not hold, so that it proves the rest of its scope as
// a complete listing would: it says it records its places
// (UnreadRecorded); it reached the end of its scope, states its
// count of unreadable entries, and complete as that count makes it; it
// states its filters and exclusions, applies no filter but
// one_file_system, whose directories on another device it records as
// places, and excludes nothing but its own output directories
// (OwnOutputExclusions), whose keys it names (a filter or another
// exclusion leaves out entries anywhere); and, when the count is not 0,
// it records places of its own (not UnreadTruncated), as many of them
// that are not directories on another device as it counts. Keys at or
// under an own output directory remain unread: Located proves nothing
// there.
func (c *Coverage) Located() bool {
	if c == nil || !c.UnreadRecorded || c.StopReason == nil || *c.StopReason != "end_of_scope" || c.Unreadable == nil || c.UnreadTruncated ||
		c.Complete == nil || *c.Complete != (*c.Unreadable == 0) {
		return false
	}
	if c.Filters == nil || c.Exclusions == nil {
		return false
	}
	for _, x := range c.Exclusions {
		if !slices.Contains(c.OwnOutputExclusions, x) {
			return false
		}
	}
	for _, f := range c.Filters {
		if f.Filter != "one_file_system" || f.Value != nil {
			return false
		}
	}
	return *c.Unreadable == 0 || unreadablePlaces(c.Unread) >= *c.Unreadable
}

// unreadablePlaces counts the places of us that are not directories on
// another device.
func unreadablePlaces(us []Unread) int64 {
	var n int64
	for _, u := range us {
		if u.Reason != UnreadOtherDevice {
			n++
		}
	}
	return n
}

// Filter is one filter that limited a listing: the option's name in snake
// case (modified_since for --modified-since) and its value, nil for an
// option that takes none (one_file_system, no_dirs). A time is RFC 3339
// in UTC with six fraction digits; a pattern is one filter each.
type Filter struct {
	Filter string  `json:"filter"`
	Value  *string `json:"value"`
}

// String is the filter as name=value, or its name without a value.
func (f Filter) String() string {
	if f.Value == nil {
		return f.Filter
	}
	return f.Filter + "=" + *f.Value
}

// Collected is what a listing read beyond the columns every row of its
// schema carries: its metadata tier (names, stat, statx or links; nil for a
// source without tiers) and the optional columns it asked for (an S3
// listing's owner_id, a local tree's link_target). A nullable column not
// named here and outside the tier is null because the source did not
// report it, not because the listing did not ask.
type Collected struct {
	Metadata *string  `json:"metadata"`
	Columns  []string `json:"columns"`
}

// ParseMetadata reads m's extensions.swath. Its version must be the
// integer MetadataVersion or PartialMetadataVersion, else (absent
// included) a SemanticError of KindSchema: "unsupported swath metadata
// version". A member of another type than swath writes (a malformed
// extension), and a partial refreshed range in a manifest of
// MetadataVersion, is a SemanticError of KindMetadata; members swath does
// not define are ignored.
func ParseMetadata(m seekparquet.Metadata) (Metadata, error) {
	out := Metadata{Manifest: m, SchemaID: SchemaID(m.SchemaID)}
	raw, ok := m.Extension(Extension)
	if !ok {
		return out, nil
	}
	var v struct {
		Version json.RawMessage `json:"version"`
	}
	if err := json.Unmarshal(raw, &v); err != nil {
		return Metadata{}, &SemanticError{Kind: KindMetadata, Err: err}
	}
	version := 0
	for _, known := range []int{MetadataVersion, PartialMetadataVersion} {
		if string(v.Version) == strconv.Itoa(known) {
			version = known
		}
	}
	if version == 0 {
		got := string(v.Version)
		if got == "" {
			got = "absent"
		}
		return Metadata{}, semantic(KindSchema, "", nil, "unsupported swath metadata version: extensions.swath.version %s, this reader reads %d and %d", got, MetadataVersion, PartialMetadataVersion)
	}
	var x struct {
		PublishedAt           *time.Time       `json:"published_at"`
		Source                *SourceInfo      `json:"source"`
		Scope                 *Scope           `json:"scope"`
		Coverage              *Coverage        `json:"coverage"`
		Collected             *Collected       `json:"collected"`
		CommittedObjectBytes  *int64           `json:"committed_object_bytes"`
		Filesystem            *FilesystemSpace `json:"filesystem"`
		WrittenBy             *WrittenBy       `json:"written_by"`
		RootDirectory         *RootDirectory   `json:"root_directory"`
		RefreshedRanges       []RefreshedRange `json:"refreshed_ranges"`
		InitialManifestSHA256 *string          `json:"initial_manifest_sha256"`
		Origin                json.RawMessage  `json:"origin"`
		SourceTime            *SourceTime      `json:"source_time"`
	}
	if err := json.Unmarshal(raw, &x); err != nil {
		return Metadata{}, &SemanticError{Kind: KindMetadata, Err: err}
	}
	if err := checkRefreshed(x.RefreshedRanges, x.InitialManifestSHA256, version, out.SchemaID == LocalV1); err != nil {
		return Metadata{}, &SemanticError{Kind: KindMetadata, Err: err}
	}
	if err := checkCoverageUnread(x.Coverage, x.Scope); err != nil {
		return Metadata{}, &SemanticError{Kind: KindMetadata, Err: fmt.Errorf("coverage: %w", err)}
	}

	out.Swath, out.Version, out.PublishedAt, out.Source, out.Scope, out.Coverage, out.CommittedObjectBytes = true, version, x.PublishedAt, x.Source, x.Scope, x.Coverage, x.CommittedObjectBytes
	out.Collected, out.Filesystem, out.WrittenBy = x.Collected, x.Filesystem, x.WrittenBy
	out.RefreshedRanges, out.InitialManifestSHA256 = x.RefreshedRanges, x.InitialManifestSHA256
	out.RootDirectory = x.RootDirectory
	out.Origin, out.SourceTime = x.Origin, x.SourceTime
	if string(out.Origin) == "null" { // a null member is a missing one: a listing's
		out.Origin = nil
	}
	return out, nil
}

// OriginKind is the kind of what the dataset was imported from:
// OriginS3Inventory, OriginS3Metadata, OriginGCSInsights, OriginGCSInventory,
// OriginHDFSImage, OriginListing or a kind this reader does not know.
// Empty for a dataset a listing made, and for an origin without a kind.
func (m Metadata) OriginKind() string {
	var o struct {
		Kind string `json:"kind"`
	}
	if json.Unmarshal(m.Origin, &o) != nil {
		return ""
	}
	return o.Kind
}

// Origin kinds swath import writes: each is the command word of the kind
// (swath import s3-inventory), which the importer takes from here.
const (
	OriginS3Inventory  = "s3-inventory"
	OriginS3Metadata   = "s3-metadata"
	OriginGCSInsights  = "gcs-insights"
	OriginGCSInventory = "gcs-inventory"
	OriginHDFSImage    = "hdfs-fsimage"
	OriginListing      = "listing"
)

// checkRefreshed refuses refreshed ranges a reader cannot date answers
// by: a range without both keys and both times, an empty or reversed
// range, a window that ends before it starts, ranges out of key order or
// overlapping; unread places it cannot locate: a place without a key or a
// reason, places out of key order or repeated, places recorded beside
// UnreadTruncated, a place that leaves out no key of its range, a count
// without UnreadTruncated or a negative one; a
// partial range in a manifest of a version older readers take for
// complete reads; and an initial digest that is not lowercase hex SHA-256.
func checkRefreshed(ranges []RefreshedRange, initial *string, version int, local bool) error {
	for i, r := range ranges {
		if err := r.Check(local); err != nil {
			return fmt.Errorf("refreshed range %d: %w", i, err)
		}
		switch {
		case r.Partial() && version < PartialMetadataVersion:
			return fmt.Errorf("refreshed range %d is partial in a manifest of version %d", i, version)
		case i > 0 && bytes.Compare(ranges[i-1].EndKey, r.StartKey) > 0:
			return fmt.Errorf("refreshed range %d is not after range %d", i, i-1)
		}
	}
	if initial != nil && !isSHA256(*initial) {
		return errors.New("initial_manifest_sha256 is not a lowercase hex SHA-256")
	}
	return nil
}

// checkCoverageUnread refuses the places a listing records that do not
// locate its unread entries: places beside unread_truncated, without a
// count of unreadable entries, fewer than it counts (but for directories
// on another device), without a key or a reason, out of key order or
// repeated, or outside the listing's scope.
func checkCoverageUnread(c *Coverage, scope *Scope) error {
	if c == nil || c.Unread == nil {
		return nil
	}
	var prefix []byte
	if scope != nil && scope.Prefix != nil {
		prefix = []byte(*scope.Prefix)
	}
	switch {
	case c.UnreadTruncated:
		return errors.New("unread places recorded beside unread_truncated")
	case c.Unreadable == nil:
		return errors.New("unread places recorded without an unreadable count")
	case unreadablePlaces(c.Unread) < *c.Unreadable:
		return fmt.Errorf("%d unread places recorded for %d unreadable entries", unreadablePlaces(c.Unread), *c.Unreadable)
	}
	for i, u := range c.Unread {
		switch {
		case len(u.Key) == 0 || u.Reason == "":
			return fmt.Errorf("unread place %d lacks a key or a reason", i)
		case i > 0 && bytes.Compare(c.Unread[i-1].Key, u.Key) >= 0:
			return fmt.Errorf("unread place %d is not after place %d", i, i-1)
		case !bytes.HasPrefix(u.Key, prefix):
			return fmt.Errorf("unread place %d lies outside the listing's scope", i)
		}
	}
	return nil
}

// Check refuses, on its own, a refreshed range that ParseMetadata
// refuses in a manifest of a listing whose keys are of a local tree's form
// (local) or not: one without both keys and both times, empty or
// reversed, whose window ends before it starts, or whose places do not
// locate a gap (a place without a key or a reason, places out of key
// order or repeated, places beside UnreadTruncated, a place that leaves
// out no key of the range, a count without UnreadTruncated or a negative
// one). What it says of ranges together, and of the manifest's version,
// only ParseMetadata checks.
func (r *RefreshedRange) Check(local bool) error {
	switch {
	case len(r.StartKey) == 0 || r.EndKey == nil || r.ListingStartedAt.IsZero() || r.ListingFinishedAt.IsZero():
		return errors.New("a key or a time missing")
	case bytes.Compare(r.StartKey, r.EndKey) >= 0:
		return errors.New("the end key not after the start key")
	case r.ListingFinishedAt.Before(r.ListingStartedAt):
		return errors.New("finished before it started")
	}
	return checkUnread(*r, local)
}

// checkUnread refuses the unread places of r that do not locate a gap,
// for keys of a local listing's form or not.
func checkUnread(r RefreshedRange, local bool) error {
	switch {
	case r.UnreadTruncated && r.Unread != nil:
		return errors.New("unread places recorded beside unread_truncated")
	case r.Unreadable != nil && !r.UnreadTruncated:
		return errors.New("an unreadable count without unread_truncated")
	case r.Unreadable != nil && *r.Unreadable < 0:
		return errors.New("a negative unreadable count")
	}
	for i, u := range r.Unread {
		switch {
		case len(u.Key) == 0 || u.Reason == "":
			return fmt.Errorf("unread place %d lacks a key or a reason", i)
		case i > 0 && bytes.Compare(r.Unread[i-1].Key, u.Key) >= 0:
			return fmt.Errorf("unread place %d is not after place %d", i, i-1)
		case !u.coversAny(r.StartKey, r.EndKey, local):
			return fmt.Errorf("unread place %d leaves out no key of its range", i)
		}
	}
	return nil
}
