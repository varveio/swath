// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package patch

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

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// ErrRefused means the dataset cannot take a patch soundly: it is not a
// local listing, or its listing left out entries a complete walk holds,
// so that a key the walk did not find need not be gone.
var ErrRefused = errors.New("patch: the dataset cannot take the patch")

// manifestDir is the directory under the dataset root that holds the
// manifests Apply writes.
const manifestDir = "manifests"

// Version is a manifest Apply wrote: its path relative to the dataset
// root, slash-separated, to open with seekparquet.OpenOptions.Manifest,
// and the lowercase hex SHA-256 of its bytes, which names it.
type Version struct {
	Manifest string
	SHA256   string
}

// Apply writes a new version of the local listing dataset d, opened from
// the directory root, in which the rows the capture res describes replace
// the walked directory's and the restated directories': for the walked
// directory "f/", the key "f" and every key that begins with "f/"; for
// each directory "p/" above it, the keys "p" and "p/" alone. Keys that
// sort between "f" and "f/", such as "f.txt", stay as they are. A
// directory the walk found absent leaves its keys empty. part is the path
// of the part Write wrote, relative to root and slash-separated, or ""
// when Write wrote none (res.Rows is 0). d's manifest is not changed.
//
// The new manifest carries d's extensions.swath with published_at set to
// publishedAt, the replaced key ranges added to refreshed with the walk's
// window (a later range replaces what it covers of an earlier one),
// origin_manifest_sha256 naming the dataset's first manifest, and no
// committed_object_bytes. It is written under root as
// manifests/<sha256>.json through a temporary file, synced, renamed, and
// its directory and root synced; writing a manifest that exists is not an
// error.
//
// Apply refuses with ErrRefused a dataset that is not a local listing,
// one whose coverage does not state its filters and exclusions, one
// filtered by anything but one_file_system, one with an exclusion at,
// under or above a replaced key, keys outside its scope, and a Result
// whose Collected is not the dataset's extensions.swath.collected: a part
// that lacks a column the listing collected, or holds one it did not. A
// Result without a window, a part that disagrees with it, and a part with
// a row outside the replaced keys are listing.ErrInvalidRequest. It writes
// nothing when it refuses.
func Apply(ctx context.Context, d *reader.Dataset, root, part string, res Result, publishedAt time.Time) (Version, error) {
	meta := d.Metadata()
	spans, ranges, err := replaced(res, part)
	if err != nil {
		return Version{}, err
	}
	if err := admit(meta, ranges, res.Collected); err != nil {
		return Version{}, err
	}

	m, err := d.SeekParquet().ReplaceSpans(ctx, spans, seekparquet.Replacement{Path: part, SHA256: res.SHA256}, nil)
	if err != nil {
		if errors.Is(err, seekparquet.ErrInvalidRequest) {
			return Version{}, fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
		}
		return Version{}, fmt.Errorf("patch: %w", err)
	}
	m.Extensions, err = refreshedExtensions(meta, m.Extensions, ranges, res, publishedAt)
	if err != nil {
		return Version{}, err
	}
	b, err := seekparquet.MarshalManifest(m)
	if err != nil {
		return Version{}, fmt.Errorf("patch: %w", err)
	}

	sum := sha256.Sum256(b)
	v := Version{SHA256: hex.EncodeToString(sum[:])}
	v.Manifest = path.Join(manifestDir, v.SHA256+".json")
	if err := writeManifest(ctx, root, v.Manifest, b); err != nil {
		return Version{}, err
	}
	return v, nil
}

// keyRange is the keys from start, included, to end, excluded.
type keyRange struct {
	start, end []byte
}

// exactRange is the range of key alone, prefixRange that of the keys that
// begin with a directory's key, which ends in "/".
func exactRange(key []byte) keyRange {
	return keyRange{start: key, end: append(bytes.Clone(key), 0)}
}

func prefixRange(dir []byte) keyRange {
	end := bytes.Clone(dir)
	end[len(end)-1]++
	return keyRange{start: dir, end: end}
}

func (r keyRange) overlaps(o keyRange) bool {
	return bytes.Compare(r.start, o.end) < 0 && bytes.Compare(o.start, r.end) < 0
}

// replaced checks res and part against each other and returns the key
// spans the patch replaces, in key order, and their ranges.
func replaced(res Result, part string) ([]seekparquet.Span, []keyRange, error) {
	prefix := res.Prefix
	switch {
	case len(prefix) < 2 || prefix[len(prefix)-1] != '/':
		return nil, nil, fmt.Errorf("%w: the Result names no directory below the root", listing.ErrInvalidRequest)
	case res.Started.IsZero() || res.Finished.IsZero() || res.Finished.Before(res.Started):
		return nil, nil, fmt.Errorf("%w: the Result has no acquisition window", listing.ErrInvalidRequest)
	case (res.Rows == 0) != (part == ""):
		return nil, nil, fmt.Errorf("%w: a part is named exactly when the Result has rows", listing.ErrInvalidRequest)
	case res.Directory != nil && !bytes.Equal(res.Directory.Key, prefix):
		return nil, nil, fmt.Errorf("%w: the Result's directory is not its prefix", listing.ErrInvalidRequest)
	}

	var ranges []keyRange
	for i, a := range res.Ancestors {
		key := a.Key
		if len(key) < 2 || key[len(key)-1] != '/' || len(key) >= len(prefix) || !bytes.HasPrefix(prefix, key) ||
			i > 0 && bytes.Compare(res.Ancestors[i-1].Key, key) >= 0 {
			return nil, nil, fmt.Errorf("%w: the Result's ancestors are not directories above its prefix, in key order", listing.ErrInvalidRequest)
		}
		ranges = append(ranges, exactRange(key[:len(key)-1]), exactRange(key))
	}
	ranges = append(ranges, exactRange(prefix[:len(prefix)-1]), prefixRange(prefix))

	spans := make([]seekparquet.Span, len(ranges))
	for i, r := range ranges {
		spans[i] = seekparquet.Span{Start: r.start, End: r.end}
	}
	return spans, ranges, nil
}

// admit refuses a dataset whose rows, in ranges, a complete walk does not
// soundly replace: one that is not a local listing; one that does not
// state its filters and exclusions; one filtered by anything but
// one_file_system, which a live walk keeps to as well (it does not enter
// another device, and a walk that meets one is incomplete); one with an
// exclusion whose keys meet ranges; ranges outside its scope; and a patch
// whose rows hold other columns than the listing collected.
//
// A listing that stopped early or could not read some entries is
// admitted: a complete walk's rows are its directory's whole content,
// whatever the listing held there.
func admit(m reader.Metadata, ranges []keyRange, collected reader.Collected) error {
	if m.SchemaID != reader.LocalV1 || m.Source == nil || m.Source.Kind == nil || *m.Source.Kind != "local" {
		return fmt.Errorf("%w: not a local listing", ErrRefused)
	}
	if !sameCollected(m.Collected, collected) {
		return fmt.Errorf("%w: the patch's rows do not hold the columns the listing collected", ErrRefused)
	}
	c := m.Coverage
	if c == nil || c.Filters == nil || c.Exclusions == nil {
		return fmt.Errorf("%w: the manifest does not state the listing's filters and exclusions", ErrRefused)
	}
	for _, f := range c.Filters {
		if f.Filter != "one_file_system" {
			return fmt.Errorf("%w: the listing is filtered (%s)", ErrRefused, f)
		}
	}
	for _, x := range c.Exclusions {
		excluded := []keyRange{exactRange([]byte(x))}
		if strings.HasSuffix(x, "/") {
			excluded = append(excluded, prefixRange([]byte(x)))
		}
		for _, e := range excluded {
			if slices.ContainsFunc(ranges, e.overlaps) {
				return fmt.Errorf("%w: the listing excluded %q, which the patch would restate", ErrRefused, x)
			}
		}
	}

	scope := m.Scope
	if scope == nil || scope.Kind == nil || *scope.Kind != "whole" && (*scope.Kind != "prefix" || scope.Prefix == nil) {
		return fmt.Errorf("%w: the manifest records no scope", ErrRefused)
	}
	if *scope.Kind == "prefix" {
		for _, r := range ranges {
			if !strings.HasPrefix(string(r.start), *scope.Prefix) {
				return fmt.Errorf("%w: key %q is outside the listing's scope", ErrRefused, r.start)
			}
		}
	}
	return nil
}

// sameCollected reports whether a listing that collected listed, nil when
// its manifest records nothing, has the columns of a patch that collected
// captured: the same metadata tier and the same optional columns.
func sameCollected(listed *reader.Collected, captured reader.Collected) bool {
	if listed == nil || listed.Metadata == nil || captured.Metadata == nil || *listed.Metadata != *captured.Metadata {
		return false
	}
	a, b := slices.Sorted(slices.Values(listed.Columns)), slices.Sorted(slices.Values(captured.Columns))
	return slices.Equal(a, b)
}

// refreshedRange is a member of extensions.swath.refreshed as Apply
// writes it (reader.RefreshedRange reads it).
type refreshedRange struct {
	StartKey          []byte        `json:"start_key_base64"`
	EndKey            []byte        `json:"end_key_base64"`
	ListingStartedAt  jsontime.Time `json:"listing_started_at"`
	ListingFinishedAt jsontime.Time `json:"listing_finished_at"`
}

// refreshedExtensions is ext, the extensions of the replaced manifest,
// with extensions.swath changed as Apply states. m is the metadata of the
// manifest the patch applies to.
func refreshedExtensions(m reader.Metadata, ext json.RawMessage, ranges []keyRange, res Result, publishedAt time.Time) (json.RawMessage, error) {
	origin := m.OriginManifestSHA256
	if origin == nil {
		sum := sha256.Sum256(m.Manifest.Manifest)
		o := hex.EncodeToString(sum[:])
		origin = &o
	}
	merged := mergeRefreshed(m.Refreshed, ranges, res.Started, res.Finished)

	namespaces, err := members(ext)
	if err != nil {
		return nil, err
	}
	i := slices.IndexFunc(namespaces, func(n member) bool { return n.name == reader.Extension })
	if i < 0 {
		return nil, fmt.Errorf("%w: the manifest has no extensions.swath", ErrRefused)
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
		{"refreshed", merged},
		{"origin_manifest_sha256", *origin},
	} {
		if swath, err = setMember(swath, set.name, set.value); err != nil {
			return nil, err
		}
	}
	namespaces[i].value = object(swath)
	return object(namespaces), nil
}

// mergeRefreshed is the refreshed ranges of old with ranges added, dated
// started to finished, in key order: an old range keeps what ranges do
// not cover of it, clipped or split.
func mergeRefreshed(old []reader.RefreshedRange, ranges []keyRange, started, finished time.Time) []refreshedRange {
	var out []refreshedRange
	for _, o := range old {
		pieces := []keyRange{{start: o.StartKey, end: o.EndKey}}
		for _, r := range ranges {
			pieces = subtract(pieces, r)
		}
		for _, p := range pieces {
			out = append(out, refreshedRange{p.start, p.end, jsontime.Of(*o.ListingStartedAt), jsontime.Of(*o.ListingFinishedAt)})
		}
	}
	for _, r := range ranges {
		out = append(out, refreshedRange{r.start, r.end, jsontime.Of(started), jsontime.Of(finished)})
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
		return nil, fmt.Errorf("%w: the manifest's extensions are not an object", ErrRefused)
	}
	var out []member
	for dec.More() {
		tok, err := dec.Token()
		if err != nil {
			return nil, fmt.Errorf("patch: the manifest's extensions: %w", err)
		}
		var v json.RawMessage
		if err := dec.Decode(&v); err != nil {
			return nil, fmt.Errorf("patch: the manifest's extensions: %w", err)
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
		return nil, fmt.Errorf("patch: %w", err)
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

// writeManifest writes b at rel under root through a temporary file in
// its directory: synced, renamed, then the directory and root synced.
func writeManifest(ctx context.Context, root, rel string, b []byte) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	dir := filepath.Join(root, manifestDir)
	if err := os.MkdirAll(dir, 0o755); err != nil {
		return fmt.Errorf("patch: %w", err)
	}
	f, err := os.CreateTemp(dir, ".manifest.*.tmp")
	if err != nil {
		return fmt.Errorf("patch: %w", err)
	}
	tmp := f.Name()

	_, err = f.Write(b)
	if err == nil {
		err = f.Chmod(0o644)
	}
	if err == nil {
		err = f.Sync()
	}
	err = errors.Join(err, f.Close())
	if err == nil {
		err = os.Rename(tmp, filepath.Join(root, filepath.FromSlash(rel)))
	}
	if err != nil {
		os.Remove(tmp)
		return fmt.Errorf("patch: %w", err)
	}

	if err := errors.Join(dataset.SyncDir(dir), dataset.SyncDir(root)); err != nil {
		return fmt.Errorf("patch: sync after %s: %w", rel, err)
	}
	return nil
}
