// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path"
	"path/filepath"
	"slices"
	"strings"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// keyRange is the keys from start, included, to end, excluded.
type keyRange struct {
	start, end []byte
}

// exactRange is the range of key alone, prefixRange that of the keys that
// begin with a directory's key, which ends in "/".
func exactRange(key string) keyRange {
	return keyRange{start: []byte(key), end: append([]byte(key), 0)}
}

func prefixRange(dir string) keyRange {
	end := []byte(dir)
	end[len(end)-1]++
	return keyRange{start: []byte(dir), end: end}
}

func (r keyRange) overlaps(o keyRange) bool {
	return bytes.Compare(r.start, o.end) < 0 && bytes.Compare(o.start, r.end) < 0
}

// datedRange is a replaced key range and the window of the read that
// restated it.
type datedRange struct {
	keyRange
	window
}

// replacedRanges are the key ranges a refresh of prefix replaces, in key
// order: for each directory "p/" above it (ancestorsOf), the keys "p" and
// "p/"; then the key "f" and the keys that begin with "f/", prefix being
// "f/".
func replacedRanges(prefix string) []keyRange {
	var out []keyRange
	for _, a := range ancestorsOf(prefix) {
		out = append(out, exactRange(a[:len(a)-1]), exactRange(a))
	}
	return append(out, exactRange(prefix[:len(prefix)-1]), prefixRange(prefix))
}

// admit refuses, with ErrIncompatibleDataset, a listing whose rows in
// ranges a complete walk does not soundly replace: one that is not a local
// listing; one that does not state its filters and exclusions; one filtered
// by anything but one_file_system, which a live walk keeps to as well (it
// does not enter another device, and a walk that meets one is
// incomplete); one with an exclusion whose keys meet ranges; and ranges
// outside its scope.
//
// A listing that stopped early or could not read some entries is
// admitted: a complete walk's rows are its directory's whole content,
// whatever the listing held there.
func admit(m reader.Metadata, ranges []keyRange) error {
	if m.SchemaID != reader.LocalV1 || m.Source == nil || m.Source.Kind == nil || *m.Source.Kind != "local" {
		return fmt.Errorf("%w: not a local listing", ErrIncompatibleDataset)
	}
	c := m.Coverage
	if c == nil || c.Filters == nil || c.Exclusions == nil {
		return fmt.Errorf("%w: the manifest does not state the listing's filters and exclusions", ErrIncompatibleDataset)
	}
	for _, f := range c.Filters {
		if f.Filter != "one_file_system" {
			return fmt.Errorf("%w: the listing is filtered (%s)", ErrIncompatibleDataset, f)
		}
	}
	for _, x := range c.Exclusions {
		excluded := []keyRange{exactRange(x)}
		if strings.HasSuffix(x, "/") {
			excluded = append(excluded, prefixRange(x))
		}
		for _, e := range excluded {
			if slices.ContainsFunc(ranges, e.overlaps) {
				return fmt.Errorf("%w: the listing excluded %q, which the refresh would restate", ErrIncompatibleDataset, x)
			}
		}
	}

	scope := m.Scope
	if scope == nil || scope.Kind == nil || *scope.Kind != "whole" && (*scope.Kind != "prefix" || scope.Prefix == nil) {
		return fmt.Errorf("%w: the manifest records no scope", ErrIncompatibleDataset)
	}
	if *scope.Kind == "prefix" {
		for _, r := range ranges {
			if !strings.HasPrefix(string(r.start), *scope.Prefix) {
				return fmt.Errorf("%w: key %q is outside the listing's scope", ErrIncompatibleDataset, r.start)
			}
		}
	}
	return nil
}

// newVersion is the manifest of the version of base in which rep's rows
// replace the rows of ranges, as bytes: base's manifest with the ranges'
// rows replaced and its extensions.swath changed as PrepareDirectory
// states. root is base's directory.
func newVersion(ctx context.Context, base *reader.Dataset, root string, rep seekparquet.Replacement, ranges []datedRange, publishedAt time.Time) ([]byte, error) {
	spans := make([]seekparquet.Span, len(ranges))
	for i, r := range ranges {
		spans[i] = seekparquet.Span{Start: r.start, End: r.end}
	}
	m, err := replaceSpans(ctx, base, root, spans, rep)
	if errors.Is(err, seekparquet.ErrInvalidRequest) {
		return nil, fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	if err != nil {
		return nil, fmt.Errorf("refresh: %w", err)
	}

	if m.Extensions, err = refreshedExtensions(base.Metadata(), m.Extensions, ranges, publishedAt); err != nil {
		return nil, err
	}
	b, err := seekparquet.MarshalManifest(m)
	if err != nil {
		return nil, fmt.Errorf("refresh: %w", err)
	}
	return b, nil
}

// replaceSpans is base's manifest with the rows of spans replaced by rep's
// (seekparquet.Dataset.ReplaceSpans). A base that already names rep's
// part, written by an earlier refresh of the same rows, cannot take it as
// a replacement: every row of the part lies in spans, so emptying them
// first drops every entry that names it, and the replacement is made on
// that emptied manifest, opened from a temporary file under root that is
// removed on return.
func replaceSpans(ctx context.Context, base *reader.Dataset, root string, spans []seekparquet.Span, rep seekparquet.Replacement) (seekparquet.Manifest, error) {
	d := base.SeekParquet()
	if rep.Path == "" || !slices.ContainsFunc(d.Metadata().Parts, func(e seekparquet.PartEntry) bool { return e.File.Path == rep.Path }) {
		return d.ReplaceSpans(ctx, spans, rep, nil)
	}

	emptied, err := d.ReplaceSpans(ctx, spans, seekparquet.Replacement{}, nil)
	if err != nil {
		return seekparquet.Manifest{}, err
	}
	b, err := seekparquet.MarshalManifest(emptied)
	if err != nil {
		return seekparquet.Manifest{}, err
	}
	tmp, err := writeTemp(filepath.Join(root, manifestDir), ".emptied-*.tmp", b)
	if err != nil {
		return seekparquet.Manifest{}, err
	}
	defer os.Remove(tmp)

	e, err := seekparquet.OpenDir(ctx, root, seekparquet.OpenOptions{ManifestPath: path.Join(manifestDir, filepath.Base(tmp))})
	if err != nil {
		return seekparquet.Manifest{}, err
	}
	defer e.Close()
	return e.ReplaceSpans(ctx, spans, rep, nil)
}

// refreshedRange is a member of extensions.swath.refreshed_ranges as a
// refresh writes it (reader.RefreshedRange reads it).
type refreshedRange struct {
	StartKey          []byte        `json:"start_key_base64"`
	EndKey            []byte        `json:"end_key_base64"`
	ListingStartedAt  jsontime.Time `json:"listing_started_at"`
	ListingFinishedAt jsontime.Time `json:"listing_finished_at"`
}

// refreshedExtensions is ext, the extensions of the new manifest as
// ReplaceSpans carried them from base's (whose metadata is m), with
// extensions.swath's published_at, written_by, refreshed_ranges and
// initial_manifest_sha256 set and committed_object_bytes removed.
func refreshedExtensions(m reader.Metadata, ext json.RawMessage, ranges []datedRange, publishedAt time.Time) (json.RawMessage, error) {
	initial := m.InitialManifestSHA256
	if initial == nil {
		sum := sha256.Sum256(m.Manifest.Manifest)
		i := hex.EncodeToString(sum[:])
		initial = &i
	}

	namespaces, err := members(ext)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(namespaces, func(n member) bool { return n.name == reader.Extension })
	if i < 0 {
		return nil, fmt.Errorf("%w: the manifest has no extensions.swath", ErrIncompatibleDataset)
	}
	swath, err := members(namespaces[i].value)
	if err != nil {
		return nil, err
	}

	swath = slices.DeleteFunc(swath, func(x member) bool { return x.name == "committed_object_bytes" })
	for _, set := range []struct {
		name  string
		value any
	}{
		{"published_at", jsontime.Of(publishedAt)},
		{"written_by", buildinfo.Read()},
		{"refreshed_ranges", mergeRefreshed(m.RefreshedRanges, ranges)},
		{"initial_manifest_sha256", *initial},
	} {
		if swath, err = setMember(swath, set.name, set.value); err != nil {
			return nil, err
		}
	}
	namespaces[i].value = object(swath)
	return object(namespaces), nil
}

// mergeRefreshed is the refreshed ranges of old with ranges added, in key
// order: an old range keeps what ranges do not cover of it, clipped or
// split, with its own window.
func mergeRefreshed(old []reader.RefreshedRange, ranges []datedRange) []refreshedRange {
	var out []refreshedRange
	for _, o := range old {
		pieces := []keyRange{{start: o.StartKey, end: o.EndKey}}
		for _, r := range ranges {
			pieces = subtract(pieces, r.keyRange)
		}
		for _, p := range pieces {
			out = append(out, refreshedRange{p.start, p.end, jsontime.Of(o.ListingStartedAt), jsontime.Of(o.ListingFinishedAt)})
		}
	}
	for _, r := range ranges {
		out = append(out, refreshedRange{r.start, r.end, jsontime.Of(r.started), jsontime.Of(r.finished)})
	}

	slices.SortFunc(out, func(a, b refreshedRange) int { return bytes.Compare(a.StartKey, b.StartKey) })
	return out
}

// subtract is pieces less the keys of r.
func subtract(pieces []keyRange, r keyRange) []keyRange {
	var out []keyRange
	for _, p := range pieces {
		if !p.overlaps(r) {
			out = append(out, p)
			continue
		}
		if bytes.Compare(p.start, r.start) < 0 {
			out = append(out, keyRange{p.start, r.start})
		}
		if bytes.Compare(r.end, p.end) < 0 {
			out = append(out, keyRange{r.end, p.end})
		}
	}
	return out
}

// member is one member of a JSON object, its value as written.
type member struct {
	name  string
	value json.RawMessage
}

// members are the members of the JSON object raw, in their order.
func members(raw json.RawMessage) ([]member, error) {
	dec := json.NewDecoder(bytes.NewReader(raw))
	if tok, err := dec.Token(); err != nil || tok != json.Delim('{') {
		return nil, fmt.Errorf("%w: the manifest's extensions are not an object", ErrIncompatibleDataset)
	}
	var out []member
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("refresh: the manifest's extensions: %w", err)
		}
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			return nil, fmt.Errorf("refresh: the manifest's extensions: %w", err)
		}
		out = append(out, member{name: tok.(string), value: v})
	}
	return out, nil
}

// setMember sets the member name to v: in its place when it is there,
// else last.
func setMember(ms []member, name string, v any) ([]member, error) {
	b, err := json.Marshal(v)
	if err != nil {
		return nil, fmt.Errorf("refresh: %w", err)
	}
	if i := slices.IndexFunc(ms, func(m member) bool { return m.name == name }); i >= 0 {
		ms[i].value = b
		return ms, nil
	}
	return append(ms, member{name: name, value: b}), nil
}

// object is ms as a JSON object.
func object(ms []member) json.RawMessage {
	var b bytes.Buffer
	b.WriteByte('{')
	for i, m := range ms {
		if i > 0 {
			b.WriteByte(',')
		}
		name, _ := json.Marshal(m.name) // a string always marshals
		b.Write(name)
		b.WriteByte(':')
		b.Write(m.value)
	}
	b.WriteByte('}')
	return b.Bytes()
}
