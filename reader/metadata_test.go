// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"encoding/json"
	"errors"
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
	// A caller that serialises Metadata gets no member when it is absent.
	if b, err := json.Marshal(Metadata{}); err != nil || strings.Contains(string(b), "RootDirectory") {
		t.Fatalf("serialised without root_directory: %s, %v", b, err)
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

// TestParseMetadataVersion: extensions.swath must hold version 1, the
// integer; absent, another version, or not an integer is KindSchema
// ("unsupported swath metadata version"), before any other member is read.
func TestParseMetadataVersion(t *testing.T) {
	for _, ext := range []string{
		`{"swath": {"source": {"kind": "s3"}}}`,
		`{"swath": {"version": 2, "coverage": {"complete": "a later contract"}}}`,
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
	if m, err := ParseMetadata(manifestWith(`{"swath": {"version": 1}}`)); err != nil || !m.Swath {
		t.Fatalf("version 1: %+v, %v", m, err)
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
