// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"encoding/json"
	"errors"
	"fmt"
	"math"
	"slices"
	"strings"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"
)

func manifestWith(ext string) seekparquet.Metadata {
	m := seekparquet.Metadata{SchemaID: string(S3ObjectsV1)}
	if ext != "" {
		m.Extensions = json.RawMessage(ext)
	}
	return m
}

func TestParseMetadata(t *testing.T) {
	full := manifestWith(`{"swath": {"version": 1, "published_at": "2026-11-08T18:00:00.123456Z",
		"source": {"kind": "s3", "uri": "s3://bucket/logs/", "container": "bucket"},
		"scope": {"kind": "prefix", "prefix": "logs/"},
		"coverage": {"complete": true, "stop_reason": "end_of_scope", "unreadable": 0, "exclusions": [],
			"filters": [{"filter": "modified_since", "value": "2026-11-01T00:00:00.000000Z"}, {"filter": "no_dirs", "value": null}],
			"listing_started_at": "2026-11-08T17:00:00Z", "listing_finished_at": "2026-11-08T17:59:00Z"},
		"collected": {"metadata": "statx", "columns": ["link_target"]},
		"committed_object_bytes": 81234,
		"filesystem": {"total_bytes": 994662584320, "free_bytes": 462012616704, "available_bytes": 430573547520, "measured_at": "2026-11-08T17:59:01Z"},
		"written_by": {"tool": "swath", "version": "0.4.1", "revision": "0123abcd"},
		"part_md5": ["ignored"]}, "other": {"x": 1}}`)
	m, err := ParseMetadata(full)
	if err != nil {
		t.Fatal(err)
	}
	c := m.Coverage
	if m.SchemaID != S3ObjectsV1 || !m.Swath || !m.PublishedAt.Equal(time.Date(2026, 11, 8, 18, 0, 0, 123456000, time.UTC)) ||
		*m.Source.Kind != "s3" || *m.Source.URI != "s3://bucket/logs/" || *m.Source.Container != "bucket" || *m.Scope.Kind != "prefix" || *m.Scope.Prefix != "logs/" ||
		!*c.Complete || *c.StopReason != "end_of_scope" || *c.Unreadable != 0 || c.Exclusions == nil || len(c.Filters) != 2 ||
		c.Filters[0].String() != "modified_since=2026-11-01T00:00:00.000000Z" || c.Filters[1].Filter != "no_dirs" || c.Filters[1].Value != nil ||
		*m.Collected.Metadata != "statx" || len(m.Collected.Columns) != 1 || m.Collected.Columns[0] != "link_target" ||
		c.ListingStartedAt.Hour() != 17 || c.ListingFinishedAt.Minute() != 59 || m.CommittedObjectBytes == nil || *m.CommittedObjectBytes != 81234 {
		t.Fatalf("parsed %+v", m)
	}
	if f := m.Filesystem; f == nil || *f.TotalBytes != 994662584320 || *f.FreeBytes != 462012616704 || *f.AvailableBytes != 430573547520 || f.MeasuredAt.Second() != 1 {
		t.Fatalf("filesystem %+v", f)
	}
	if w := m.WrittenBy; w == nil || *w.Tool != "swath" || *w.Version != "0.4.1" || *w.Revision != "0123abcd" {
		t.Fatalf("written_by %+v", w)
	}
	if m.SourceTime != nil || c.Consistency != nil {
		t.Fatalf("a listing has source_time %+v, consistency %v", m.SourceTime, c.Consistency)
	}
	if m.Origin != nil || m.OriginKind() != "" {
		t.Fatalf("a listing has origin %s", m.Origin)
	}
	imported, err := ParseMetadata(manifestWith(`{"swath": {"version": 1, "origin": {"kind": "s3-inventory", "format": "CSV"}}}`))
	if err != nil || imported.OriginKind() != OriginS3Inventory || string(imported.Origin) != `{"kind": "s3-inventory", "format": "CSV"}` {
		t.Fatalf("origin %s (%q), %v", imported.Origin, imported.OriginKind(), err)
	}

	// source_time and consistency: values this reader does not know are
	// handed on, and absent or null members are nil.
	m, err = ParseMetadata(manifestWith(`{"swath": {"version": 1, "source_time": {"basis": "operator", "at": "2026-11-30T01:00:00+01:00", "x": 1}, "coverage": {"consistency": "later"}}}`))
	if st := m.SourceTime; err != nil || st == nil || *st.Basis != "operator" || !st.At.Equal(time.Date(2026, 11, 30, 0, 0, 0, 0, time.UTC)) || *m.Coverage.Consistency != "later" {
		t.Fatalf("source_time %+v, %v", st, err)
	}
	m, err = ParseMetadata(manifestWith(`{"swath": {"version": 1, "source_time": {"basis": null}, "coverage": {"consistency": null}}}`))
	if st := m.SourceTime; err != nil || st == nil || st.Basis != nil || st.At != nil || m.Coverage.Consistency != nil {
		t.Fatalf("source_time %+v, %v", st, err)
	}

	// filesystem: absent or null is nil; its absent or null members are
	// nil; zero free space and free above total (a Windows quota) are
	// figures.
	for _, ext := range []string{`{"swath": {"version": 1}}`, `{"swath": {"version": 1, "filesystem": null}}`} {
		if m, err := ParseMetadata(manifestWith(ext)); err != nil || m.Filesystem != nil {
			t.Fatalf("%s: %+v, %v", ext, m.Filesystem, err)
		}
	}
	m, err = ParseMetadata(manifestWith(`{"swath": {"version": 1, "filesystem": {"total_bytes": 100, "free_bytes": 500, "available_bytes": null}}}`))
	if f := m.Filesystem; err != nil || f == nil || *f.TotalBytes != 100 || *f.FreeBytes != 500 || f.AvailableBytes != nil || f.MeasuredAt != nil {
		t.Fatalf("partial filesystem %+v, %v", f, err)
	}
	m, err = ParseMetadata(manifestWith(`{"swath": {"version": 1, "filesystem": {"total_bytes": 100, "free_bytes": 0, "available_bytes": 0}}}`))
	if f := m.Filesystem; err != nil || f == nil || f.FreeBytes == nil || *f.FreeBytes != 0 || f.AvailableBytes == nil || *f.AvailableBytes != 0 {
		t.Fatalf("a full filesystem %+v, %v", f, err)
	}

	// root_directory: absent (a manifest written before it) or null is
	// nil; each fact is independently optional; a 0 allocation is a value.
	for _, ext := range []string{`{"swath": {"version": 1}}`, `{"swath": {"version": 1, "root_directory": null}}`} {
		if m, err := ParseMetadata(manifestWith(ext)); err != nil || m.RootDirectory != nil {
			t.Fatalf("%s: %+v, %v", ext, m.RootDirectory, err)
		}
	}
	m, err = ParseMetadata(manifestWith(`{"swath": {"version": 1, "root_directory": {"dev": 18446744073709551615, "allocated_bytes": 4096}}}`))
	if r := m.RootDirectory; err != nil || r == nil || r.Dev == nil || *r.Dev != math.MaxUint64 || r.AllocatedBytes == nil || *r.AllocatedBytes != 4096 {
		t.Fatalf("root_directory %+v, %v", r, err)
	}
	m, err = ParseMetadata(manifestWith(`{"swath": {"version": 1, "root_directory": {"allocated_bytes": 0}}}`))
	if r := m.RootDirectory; err != nil || r == nil || r.Dev != nil || r.AllocatedBytes == nil || *r.AllocatedBytes != 0 {
		t.Fatalf("a known zero allocation %+v, %v", r, err)
	}
	// A caller that serializes Metadata gets no member when it is absent.
	if b, err := json.Marshal(Metadata{}); err != nil || strings.Contains(string(b), "RootDirectory") {
		t.Fatalf("serialized without root_directory: %s, %v", b, err)
	}

	// committed_object_bytes 0 is a total (a dataset of empty objects, or of none);
	// absent is unknown, never 0.
	if m, err := ParseMetadata(manifestWith(`{"swath": {"version": 1, "committed_object_bytes": 0}}`)); err != nil || m.CommittedObjectBytes == nil || *m.CommittedObjectBytes != 0 {
		t.Fatalf("committed_object_bytes 0: %+v, %v", m, err)
	}

	// Absent members are nil, present zero values are not. A manifest
	// written before written_by opens without it.
	m, err = ParseMetadata(manifestWith(`{"swath": {"version": 1, "source": {"kind": "local", "uri": "/data"}, "scope": {"kind": "whole"},
		"coverage": {"complete": false, "unreadable": 0}}}`))
	if err != nil {
		t.Fatal(err)
	}
	c = m.Coverage
	if m.PublishedAt != nil || m.Source.Container != nil || m.Scope.Prefix != nil || c.Complete == nil || *c.Complete || c.Unreadable == nil ||
		c.StopReason != nil || c.Filters != nil || c.Exclusions != nil || c.ListingStartedAt != nil || m.CommittedObjectBytes != nil || m.Collected != nil ||
		m.WrittenBy != nil {
		t.Fatalf("partial %+v %+v", m, *c)
	}

	for _, ext := range []string{"", `{}`, `{"other": {}}`} {
		m, err := ParseMetadata(manifestWith(ext))
		if err != nil || m.Swath || m.Source != nil || m.Scope != nil || m.Coverage != nil || m.PublishedAt != nil {
			t.Fatalf("%q: %+v, %v", ext, m, err)
		}
	}

	for _, ext := range []string{
		`{"swath": {"version": 1, "coverage": {"complete": "yes"}}}`,
		`{"swath": {"version": 1, "coverage": {"unreadable": 1.5}}}`,
		`{"swath": {"version": 1, "coverage": {"filters": "none"}}}`,
		`{"swath": {"version": 1, "published_at": "yesterday"}}`,
		`{"swath": {"version": 1, "committed_object_bytes": "81234"}}`,
		`{"swath": {"version": 1, "committed_object_bytes": 1.5}}`,
		`{"swath": {"version": 1, "filesystem": 5}}`,
		`{"swath": {"version": 1, "filesystem": {"total_bytes": "100"}}}`,
		`{"swath": {"version": 1, "filesystem": {"free_bytes": 1.5}}}`,
		`{"swath": {"version": 1, "filesystem": {"available_bytes": 9223372036854775808}}}`,
		`{"swath": {"version": 1, "filesystem": {"measured_at": "yesterday"}}}`,
		`{"swath": []}`,
	} {
		_, err := ParseMetadata(manifestWith(ext))
		var se *SemanticError
		if !errors.Is(err, ErrMetadata) || errors.Is(err, ErrSchema) || !errors.As(err, &se) || se.Err == nil {
			t.Errorf("%s: %v, want a metadata error with its cause", ext, err)
		}
	}
}

// TestParseMetadataVersion: extensions.swath must hold version 1 or 2, the
// integer; absent, another version, or not an integer is KindSchema
// ("unsupported swath metadata version"), before any other member is read.
func TestParseMetadataVersion(t *testing.T) {
	for _, ext := range []string{
		`{"swath": {"source": {"kind": "s3"}}}`,
		`{"swath": {"version": 3, "coverage": {"complete": "a later contract"}}}`,
		`{"swath": {"version": 0}}`,
		`{"swath": {"version": null}}`,
		`{"swath": {"version": "1"}}`,
		`{"swath": {"version": 1.0}}`,
	} {
		_, err := ParseMetadata(manifestWith(ext))
		if !errors.Is(err, ErrSchema) || errors.Is(err, ErrMetadata) || !strings.Contains(err.Error(), "unsupported swath metadata version") {
			t.Errorf("%s: %v, want an unsupported swath metadata version (schema) error", ext, err)
		}
	}
	for _, v := range []int{MetadataVersion, PartialMetadataVersion} {
		if m, err := ParseMetadata(manifestWith(fmt.Sprintf(`{"swath": {"version": %d}}`, v))); err != nil || !m.Swath || m.Version != v {
			t.Fatalf("version %d: %+v, %v", v, m, err)
		}
	}
}

// TestParseMetadataUnread: a refreshed range of a manifest of version 2
// reads the places its read could not read, in key order with their
// reasons, or unread_truncated with its count; a partial range in a
// manifest of version 1, which a reader of version 1 alone would take for
// a complete read, is malformed, as are a place without a key or a reason,
// places out of key order or repeated, places beside unread_truncated, a
// count without unread_truncated (which would read as a complete range),
// and a negative count. A reason this build does not know is read as written.
func TestParseMetadataUnread(t *testing.T) {
	const r = `"start_key_base64": "YS8=", "end_key_base64": "YTA=", "listing_started_at": "2026-11-30T10:00:00Z", "listing_finished_at": "2026-11-30T10:00:01Z"`
	m, err := ParseMetadata(manifestWith(`{"swath": {"version": 2, "refreshed_ranges": [{` + r + `, "unread": [
		{"key_base64": "YS9iLw==", "reason": "permission_denied"}, {"key_base64": "YS9j", "reason": "a later reason"}]}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	got := m.RefreshedRanges[0]
	if !got.Partial() || len(got.Unread) != 2 || string(got.Unread[0].Key) != "a/b/" || got.Unread[0].Reason != UnreadPermissionDenied || got.Unread[1].Reason != "a later reason" {
		t.Fatalf("parsed %+v", got)
	}
	m, err = ParseMetadata(manifestWith(`{"swath": {"version": 2, "refreshed_ranges": [{` + r + `, "unread_truncated": true, "unreadable": 1001}]}}`))
	if err != nil || !m.RefreshedRanges[0].Partial() || m.RefreshedRanges[0].Unreadable == nil || *m.RefreshedRanges[0].Unreadable != 1001 {
		t.Fatalf("truncated: %+v, %v", m.RefreshedRanges, err)
	}
	m, err = ParseMetadata(manifestWith(`{"swath": {"version": 2, "refreshed_ranges": [{` + r + `, "unread_truncated": true}]}}`))
	if err != nil || !m.RefreshedRanges[0].Partial() || m.RefreshedRanges[0].Unreadable != nil {
		t.Fatalf("truncated, clipped, without its count: %+v, %v", m.RefreshedRanges, err)
	}
	m, err = ParseMetadata(manifestWith(`{"swath": {"version": 1, "refreshed_ranges": [{` + r + `, "unread": []}]}}`))
	if err != nil || m.RefreshedRanges[0].Partial() {
		t.Fatalf("an empty list is a complete read: %+v, %v", m.RefreshedRanges, err)
	}

	for _, ext := range []string{
		`{"version": 1, "refreshed_ranges": [{` + r + `, "unread": [{"key_base64": "YS9iLw==", "reason": "io_error"}]}]}`,
		`{"version": 1, "refreshed_ranges": [{` + r + `, "unread_truncated": true}]}`,
		`{"version": 2, "refreshed_ranges": [{` + r + `, "unread": [{"key_base64": "", "reason": "io_error"}]}]}`,
		`{"version": 2, "refreshed_ranges": [{` + r + `, "unread": [{"key_base64": "YS9iLw=="}]}]}`,
		`{"version": 2, "refreshed_ranges": [{` + r + `, "unread": [{"key_base64": "YS9j", "reason": "io_error"}, {"key_base64": "YS9iLw==", "reason": "io_error"}]}]}`,
		`{"version": 2, "refreshed_ranges": [{` + r + `, "unread": [{"key_base64": "YS9j", "reason": "io_error"}, {"key_base64": "YS9j", "reason": "io_error"}]}]}`,
		`{"version": 2, "refreshed_ranges": [{` + r + `, "unread_truncated": true, "unread": [{"key_base64": "YS9j", "reason": "io_error"}]}]}`,
		`{"version": 2, "refreshed_ranges": [{` + r + `, "unread_truncated": true, "unreadable": -1}]}`,
		`{"version": 2, "refreshed_ranges": [{` + r + `, "unread_truncated": "yes"}]}`,
		`{"version": 2, "refreshed_ranges": [{` + r + `, "unreadable": 1}]}`,
		`{"version": 1, "refreshed_ranges": [{` + r + `, "unreadable": 1}]}`,
		`{"version": 2, "refreshed_ranges": [{` + r + `, "unread_truncated": false, "unreadable": 0}]}`,
	} {
		_, err := ParseMetadata(manifestWith(`{"swath": ` + ext + `}`))
		if !errors.Is(err, ErrMetadata) {
			t.Errorf("%s: %v, want a metadata error", ext, err)
		}
	}
}

// TestUnreadCovers: a place not read leaves out its own key and what is
// under it, never a sibling that only begins with its name: on a local
// tree a directory's key covers its name, and an entry's key, which may
// be a directory's name, covers the directory key and its subtree; on an
// object store every key that begins with it.
func TestUnreadCovers(t *testing.T) {
	for _, tc := range []struct {
		place string
		local bool
		key   string
		want  bool
	}{
		{"a/foo/", true, "a/foo/", true},
		{"a/foo/", true, "a/foo", true},
		{"a/foo/", true, "a/foo/x/y", true},
		{"a/foo/", true, "a/foobar", false},
		{"a/foo/", true, "a/foobar/", false},
		{"a/foo/", true, "a/foo.txt", false},
		{"a/foo/", true, "a/", false},
		{"a/foo/", true, "a", false},
		{"a/foo", true, "a/foo", true},
		{"a/foo", true, "a/foo/", true},
		{"a/foo", true, "a/foo/x", true},
		{"a/foo", true, "a/foobar", false},
		{"a/foo", true, "a/fo", false},
		{"logs/a", false, "logs/ab", true},
		{"logs/a", false, "logs/", false},
	} {
		if got := (Unread{Key: []byte(tc.place), Reason: UnreadIOError}).Covers([]byte(tc.key), tc.local); got != tc.want {
			t.Errorf("place %q (local %v) covers %q: %v, want %v", tc.place, tc.local, tc.key, got, tc.want)
		}
	}
}

// TestParseMetadataRefreshed: extensions.swath.refreshed_ranges reads its
// ranges in key order with their windows, and initial_manifest_sha256 its
// digest;
// a range without a key or a time, an empty or reversed one, a window that
// ends before it starts, ranges out of order or overlapping, and a digest
// that is not lowercase hex SHA-256 are malformed metadata.
func TestParseMetadataRefreshed(t *testing.T) {
	const at = `"listing_started_at": "2026-11-30T10:00:00Z", "listing_finished_at": "2026-11-30T10:00:01Z"`
	digest := strings.Repeat("0123456789abcdef", 4)
	m, err := ParseMetadata(manifestWith(`{"swath": {"version": 1, "initial_manifest_sha256": "` + digest + `", "refreshed_ranges": [
		{"start_key_base64": "YQ==", "end_key_base64": "YQA=", ` + at + `},
		{"start_key_base64": "YS8=", "end_key_base64": "YTA=", ` + at + `}]}}`))
	if err != nil {
		t.Fatal(err)
	}
	if len(m.RefreshedRanges) != 2 || string(m.RefreshedRanges[1].StartKey) != "a/" || string(m.RefreshedRanges[1].EndKey) != "a0" ||
		m.RefreshedRanges[0].ListingFinishedAt.Second() != 1 || m.InitialManifestSHA256 == nil || *m.InitialManifestSHA256 != digest {
		t.Fatalf("parsed %+v, initial %v", m.RefreshedRanges, m.InitialManifestSHA256)
	}

	for _, ext := range []string{
		`{"start_key_base64": "YQ==", "end_key_base64": "YQA=", "listing_started_at": "2026-11-30T10:00:00Z"}`,
		`{"end_key_base64": "YQA=", ` + at + `}`,
		`{"start_key_base64": "YQ==", "end_key_base64": "YQ==", ` + at + `}`,
		`{"start_key_base64": "YQ==", "end_key_base64": "YQA=", "listing_started_at": "2026-11-30T10:00:02Z", "listing_finished_at": "2026-11-30T10:00:01Z"}`,
		`{"start_key_base64": "YS8=", "end_key_base64": "YTA=", ` + at + `}, {"start_key_base64": "YQ==", "end_key_base64": "YQA=", ` + at + `}`,
		`{"start_key_base64": "YQ==", "end_key_base64": "YTA=", ` + at + `}, {"start_key_base64": "YS8=", "end_key_base64": "YTA=", ` + at + `}`,
	} {
		_, err := ParseMetadata(manifestWith(`{"swath": {"version": 1, "refreshed_ranges": [` + ext + `]}}`))
		if !errors.Is(err, ErrMetadata) {
			t.Errorf("refreshed %s: %v, want a metadata error", ext, err)
		}
	}
	for _, initial := range []string{strings.ToUpper(digest), digest[1:], digest + "0", strings.Repeat("g", 64)} {
		_, err := ParseMetadata(manifestWith(`{"swath": {"version": 1, "initial_manifest_sha256": "` + initial + `"}}`))
		if !errors.Is(err, ErrMetadata) {
			t.Errorf("initial %s: %v, want a metadata error", initial, err)
		}
	}
}

func TestParseCoverageWithoutOwnOutputEvidence(t *testing.T) {
	m, err := ParseMetadata(manifestWith(`{"swath":{"version":1,"coverage":{"complete":true,"exclusions":["out/"]}}}`))
	if err != nil {
		t.Fatal(err)
	}
	if c := m.Coverage; c == nil || c.Complete == nil || !*c.Complete ||
		!slices.Equal(c.Exclusions, []string{"out/"}) || c.OwnOutputExclusions != nil {
		t.Fatalf("coverage without own output evidence: %+v", c)
	}
}

// TestParseMetadataPlaceInItsRange: a range records only places that
// leave out some of its keys (Unread.Covers), by the listing's key form:
// an ancestor above a range clipped below it is one; a place that leaves
// out no key of its range is refused.
func TestParseMetadataPlaceInItsRange(t *testing.T) {
	for _, tc := range []struct {
		name, start, end, place string
		local, ok               bool
	}{
		{"local: a directory above the range", "YS9tL3g=", "YS9tL3k=", "YS9tLw==", true, true},
		{"local: the piece of a directory's own key", "YS9t", "YS9tAA==", "YS9tLw==", true, true},
		{"local: an ancestor two levels up", "YS9tL3g=", "YS9tL3k=", "YS8=", true, true},
		{"local: a name that only begins the range's keys", "YS9teA==", "YS9teQ==", "YS9t", true, false},
		{"local: a sibling", "YS9tL3g=", "YS9tL3k=", "YS9uLw==", true, false},
		{"local: the range's end", "YS9tL3g=", "YS9tL3k=", "YS9tL3k=", true, false},
		{"local: past the range", "YS8=", "YTA=", "Yi9tLw==", true, false},
		{"objects: a prefix above the range", "YS9tL3g=", "YS9tL3k=", "YS9tLw==", false, true},
		{"objects: a prefix of the range's keys", "YS9teA==", "YS9teQ==", "YS9t", false, true},
		{"objects: a prefix past the range's one key", "YS9t", "YS9tAA==", "YS9tLw==", false, false},
		{"objects: past the range", "YS8=", "YTA=", "Yi9tLw==", false, false},
	} {
		schema := S3ObjectsV1
		if tc.local {
			schema = LocalV1
		}
		m := manifestWith(`{"swath": {"version": 2, "refreshed_ranges": [{"start_key_base64": "` + tc.start + `", "end_key_base64": "` + tc.end +
			`", "listing_started_at": "2026-11-30T10:00:00Z", "listing_finished_at": "2026-11-30T10:00:01Z", "unread": [{"key_base64": "` + tc.place + `", "reason": "other_device"}]}]}}`)
		m.SchemaID = string(schema)
		_, err := ParseMetadata(m)
		if tc.ok && err != nil || !tc.ok && !errors.Is(err, ErrMetadata) {
			t.Errorf("%s: %v, want accepted %v", tc.name, err, tc.ok)
		}
	}
}

// TestParseMetadataCoverageUnread: a listing's places (coverage.unread)
// are read as a range's are, and refused where they do not locate each
// entry it counts as unreadable: beside unread_truncated, without the
// count, fewer than it (directories on another device aside), out of key
// order, without a reason, or outside the scope. Located reports a list
// that locates them, or nothing unread, at the end of the scope.
func TestParseMetadataCoverageUnread(t *testing.T) {
	const ab, m, q = `{"key_base64": "YS9iLw==", "reason": "permission_denied"}`, `{"key_base64": "bS8=", "reason": "other_device"}`, `{"key_base64": "cS8=", "reason": "io_error"}`
	parse := func(cov, scope string) (Metadata, error) {
		return ParseMetadata(manifestWith(`{"swath": {"version": 1, "scope": ` + scope + `, "coverage": {"stop_reason": "end_of_scope", "exclusions": [], "filters": [], "unread_recorded": true, ` + cov + `}}}`))
	}
	whole := `{"kind": "whole"}`
	for _, tc := range []struct {
		cov, scope string
		located    bool
	}{
		{`"complete": false, "unreadable": 1, "unread": [` + ab + `]`, whole, true},
		{`"complete": false, "unreadable": 1, "unread": [` + ab + `, ` + m + `]`, whole, true},
		{`"complete": true, "unreadable": 0, "unread": [` + m + `]`, whole, true},
		{`"complete": false, "unreadable": 2, "unread_truncated": true`, whole, false},
		{`"complete": false, "unreadable": 2`, whole, false},
		{`"complete": false, "unreadable": 1, "unread": [` + q + `]`, `{"kind": "prefix", "prefix": "q/"}`, true},
	} {
		got, err := parse(tc.cov, tc.scope)
		if err != nil || got.Coverage.Located() != tc.located {
			t.Errorf("%s: %v, located %v; want located %v", tc.cov, err, err == nil && got.Coverage.Located(), tc.located)
		}
	}
	for _, tc := range []struct{ cov, scope string }{
		{`"complete": false, "unreadable": 1, "unread_truncated": true, "unread": [` + ab + `]`, whole},
		{`"complete": false, "unread": [` + ab + `]`, whole},
		{`"complete": false, "unreadable": 2, "unread": [` + ab + `]`, whole},
		{`"complete": false, "unreadable": 1, "unread": [` + m + `]`, whole},
		{`"complete": false, "unreadable": 2, "unread": [` + q + `, ` + ab + `]`, whole},
		{`"complete": false, "unreadable": 1, "unread": [{"key_base64": "YS9iLw=="}]`, whole},
		{`"complete": false, "unreadable": 1, "unread": [` + ab + `]`, `{"kind": "prefix", "prefix": "q/"}`},
	} {
		if _, err := parse(tc.cov, tc.scope); !errors.Is(err, ErrMetadata) {
			t.Errorf("%s in %s: %v, want a metadata error", tc.cov, tc.scope, err)
		}
	}
}

// TestLocatedFilters: a listing that left out entries by a filter or an
// exclusion, which may be anywhere, does not locate what it does not
// hold, but for one_file_system, whose mounts it records as places, and
// its own output directories, whose keys it names; nor does one that does
// not state its filters or exclusions.
func TestLocatedFilters(t *testing.T) {
	for _, tc := range []struct {
		extra   string
		located bool
	}{
		{`"filters": [], "exclusions": []`, true},
		{`"filters": [], "exclusions": [], "unread_recorded": false`, false}, // an older listing: its mounts may be anywhere
		{`"filters": [{"filter": "one_file_system", "value": null}], "exclusions": []`, true},
		{`"filters": [{"filter": "include", "value": "*.txt"}], "exclusions": []`, false},
		{`"filters": [{"filter": "one_file_system", "value": null}, {"filter": "min_size", "value": "1"}], "exclusions": []`, false},
		{`"filters": [], "exclusions": ["a/"]`, false},
		{`"filters": [{"filter": "one_file_system", "value": null}], "exclusions": ["out/"], "own_output_exclusions": ["out/"]`, true},
		{`"filters": [], "exclusions": ["a/"], "own_output_exclusions": ["out/"]`, false},
		{`"filters": [], "exclusions": ["a/", "out/"], "own_output_exclusions": ["out/"]`, false},
		{`"exclusions": []`, false},
		{`"filters": []`, false},
	} {
		m, err := ParseMetadata(manifestWith(`{"swath": {"version": 1, "scope": {"kind": "whole"}, "coverage": {"stop_reason": "end_of_scope", "complete": true, "unreadable": 0, "unread_recorded": true, ` + tc.extra + `}}}`))
		if err != nil || m.Coverage.Located() != tc.located {
			t.Errorf("%s: %v, located %v; want %v", tc.extra, err, err == nil && m.Coverage.Located(), tc.located)
		}
	}
}
