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
	"slices"
	"strings"
	"time"
	"unicode/utf8"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/buildinfo"
	"github.com/varveio/swath/internal/jsontime"
	"github.com/varveio/swath/internal/places"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// admitCoverage refuses, with ErrIncompatibleDataset, a listing whose
// rows in ranges a complete listing of the prefix does not soundly
// replace by what its coverage c records: one that does not state its
// filters and exclusions; one filtered by a filter that is not among
// applied, the filters the opened listing applies itself (a local one
// keeps to its root's filesystem), so that a key it does not list need
// not be gone; and one with an exclusion whose keys meet ranges, an
// exclusion whose name was not UTF-8 (written with U+FFFD) meeting them
// wherever its original bytes could lie. The listing's own output
// directory (ownOutput) is the exception: it is returned, its key range
// for the read to leave out (a read of the prefix would restate every
// other key around it), unless the prefix lies at or under it, which
// leaves nothing to read.
//
// A listing that stopped early or could not read some entries is
// admitted: a complete listing's rows are its prefix's whole content,
// whatever the saved listing held there.
func admitCoverage(c *reader.Coverage, applied []reader.Filter, ranges []keyRange, prefix string) (own []string, err error) {
	if err := admitFilters(c, applied); err != nil {
		return nil, err
	}
	return admitExclusions(c, ranges, prefix)
}

// admitFilters is admitCoverage's refusal of a listing that does not
// state its filters and exclusions, or is filtered by a filter that is
// not among applied: what a listing of the source must show, which a
// patch carried from it no longer can (ApplyPatch).
func admitFilters(c *reader.Coverage, applied []reader.Filter) error {
	if c == nil || c.Filters == nil || c.Exclusions == nil {
		return fmt.Errorf("%w: the manifest does not state the listing's filters and exclusions", ErrIncompatibleDataset)
	}
	for _, f := range c.Filters {
		if !slices.ContainsFunc(applied, func(a reader.Filter) bool { return a.String() == f.String() }) {
			return fmt.Errorf("%w: the listing is filtered (%s)", ErrIncompatibleDataset, f)
		}
	}
	return nil
}

// admitExclusions is admitCoverage's refusal of a listing with an
// exclusion whose keys meet ranges, and its account of the listing's own
// output directories the read leaves out: what the saved listing alone
// decides, which ApplyPatch decides again where the listing is.
func admitExclusions(c *reader.Coverage, ranges []keyRange, prefix string) (own []string, err error) {
	if c == nil || c.Filters == nil || c.Exclusions == nil {
		return nil, fmt.Errorf("%w: the manifest does not state the listing's filters and exclusions", ErrIncompatibleDataset)
	}
	for _, x := range c.Exclusions {
		if ownOutput(c, x) {
			if strings.HasPrefix(prefix, x) {
				return nil, fmt.Errorf("%w: %q is the listing's own output, which it left out: there is nothing to read", ErrIncompatibleDataset, x)
			}
			if slices.ContainsFunc(ownRanges(x), func(o keyRange) bool { return slices.ContainsFunc(ranges, o.overlaps) }) {
				own = append(own, x)
			}
			continue
		}
		excluded := []keyRange{exactRange(x)}
		if strings.HasSuffix(x, "/") {
			excluded = append(excluded, prefixRange(x))
		}
		if i := strings.IndexRune(x, utf8.RuneError); i >= 0 {
			// The manifest's JSON spelled bytes that are not UTF-8 as
			// U+FFFD: the excluded key is one of those that begin with
			// the bytes before it.
			excluded = []keyRange{prefixRange(x[:i])}
		}
		for _, e := range excluded {
			if slices.ContainsFunc(ranges, e.overlaps) {
				return nil, fmt.Errorf("%w: the listing excluded %q, which the refresh would restate", ErrIncompatibleDataset, x)
			}
		}
	}
	return own, nil
}

// ownRanges are the keys of x, a listing's own output directory
// (ownOutput): its name without the "/", which a refresh neither reads nor
// restates whatever stands there now, and every key under it.
func ownRanges(x string) []keyRange {
	return []keyRange{exactRange(strings.TrimSuffix(x, "/")), prefixRange(x)}
}

// admitOwnEvidence refuses, with ErrIncompatibleDataset, a snapshot whose
// refreshed ranges hold a key of the listing's own output directory
// (ownRanges): a read never restates one, so such a range is no read's,
// and it would prove keys the listing left out.
func admitOwnEvidence(m reader.Metadata) error {
	c := m.Coverage
	if c == nil {
		return nil
	}
	for _, x := range c.Exclusions {
		if !ownOutput(c, x) {
			continue
		}
		for _, o := range ownRanges(x) {
			for _, r := range m.RefreshedRanges {
				if o.overlaps(keyRange{Start: r.StartKey, End: r.EndKey}) {
					return fmt.Errorf("%w: a refreshed range holds keys of %q, the listing's own output, which no read restates", ErrIncompatibleDataset, x)
				}
			}
		}
	}
	return nil
}

// ownOutput reports whether x, an exclusion of the listing whose coverage
// is c, is its own output directory as the listing recorded it: a key in
// own_output_exclusions too, a directory's (ending in "/"), whose name was
// UTF-8, so that a key read now is the directory's only when it equals x.
func ownOutput(c *reader.Coverage, x string) bool {
	return slices.Contains(c.OwnOutputExclusions, x) && len(x) > 1 && strings.HasSuffix(x, "/") && utf8.ValidString(x) && !strings.ContainsRune(x, utf8.RuneError)
}

// leaveOut is the walked range d, the last a refresh replaces, less the
// key ranges of the listing's own output directories (own) it holds, as
// the pieces it is recorded and replaced as: an own directory's keys are
// neither read, restated nor proven, and its rows, if the base has any,
// stay as they are. Each piece records the places that leave out a key of
// it (coveredBy); past the bound each records its places by a count
// alone, of 0 when the read's is, else of no number, and so does every
// piece when a place leaves out a key of none.
func leaveOut(d datedRange, own []string, local bool) []datedRange {
	pieces := []keyRange{d.keyRange}
	for _, x := range own {
		for _, o := range ownRanges(x) {
			pieces = subtract(pieces, o)
		}
	}
	if len(pieces) == 1 && bytes.Equal(pieces[0].Start, d.Start) && bytes.Equal(pieces[0].End, d.End) {
		return []datedRange{d}
	}
	out := make([]datedRange, len(pieces))
	truncated := d.gaps.truncated
	for i, p := range pieces {
		out[i] = datedRange{keyRange: p, window: d.window, gaps: gaps{count: d.gaps.count, otherDevice: d.gaps.otherDevice}}
	}
	for _, u := range d.gaps.list {
		held := false
		for i := range out {
			if slices.ContainsFunc(coveredBy(u, local), out[i].overlaps) {
				out[i].gaps.list = append(out[i].gaps.list, u)
				held = true
			}
		}
		truncated = truncated || !held
	}
	if truncated {
		// A piece holds part of the read's count, which it cannot tell,
		// unless the count is none: as a clipped range, it records 0 or
		// no count.
		for i := range out {
			out[i].gaps.list, out[i].gaps.truncated = nil, true
			out[i].gaps.countUnknown = d.gaps.count != 0
		}
	}
	return out
}

// newVersion is the manifest of the snapshot of base in which the rows of
// reps, part files in key order, replace the rows of ranges, as bytes:
// base's manifest with the ranges' rows replaced and its extensions.swath
// changed as Prepare states, and ranges as it records them (Result.Replaced).
// A manifest a reader would refuse at its default limits is
// ErrIncompatibleDataset; its extensions.swath is read back as a reader
// reads it (reader.ParseMetadata) before it is returned.
func newVersion(ctx context.Context, base *reader.Dataset, reps []seekparquet.Replacement, ranges []datedRange, rule keyRule, publishedAt time.Time) ([]byte, []reader.RefreshedRange, error) {
	spans := make([]seekparquet.Span, len(ranges))
	for i, r := range ranges {
		spans[i] = seekparquet.Span{Start: r.Start, End: r.End}
	}
	m, err := base.SeekParquet().ReplaceSpans(ctx, spans, reps, nil)
	if errors.Is(err, seekparquet.ErrInvalidRequest) {
		return nil, nil, fmt.Errorf("%w: %w", listing.ErrInvalidRequest, err)
	}
	if err != nil {
		return nil, nil, fmt.Errorf("refresh: %w", err)
	}

	// The listing's own places (coverage.unread) take their share of the
	// budget first: every snapshot carries them.
	budget := maxUnreadBytes
	if c := base.Metadata().Coverage; c != nil {
		for _, u := range c.Unread {
			budget -= places.Bytes(u)
		}
	}
	merged := mergeRefreshed(base.Metadata().RefreshedRanges, ranges, rule == entryKeys, budget)
	ext := m.Extensions
	var b []byte
	for {
		if m.Extensions, err = refreshedExtensions(base.Metadata(), ext, merged, publishedAt); err != nil {
			return nil, nil, err
		}
		if b, err = readBack(m); err == nil {
			break
		}
		// Places the reader refuses are recorded as unread_truncated
		// instead, every range's: a refresh never publishes a snapshot it
		// cannot reopen for the places it recorded.
		listed := false
		for i := range merged {
			if len(merged[i].Unread) > 0 {
				merged[i].truncate()
				listed = true
			}
		}
		if !listed {
			return nil, nil, err
		}
	}

	var replaced []reader.RefreshedRange
	for _, r := range merged {
		if r.added {
			replaced = append(replaced, reader.RefreshedRange{StartKey: r.StartKey, EndKey: r.EndKey,
				ListingStartedAt: r.ListingStartedAt.Truncate(time.Microsecond), ListingFinishedAt: r.ListingFinishedAt.Truncate(time.Microsecond),
				Unread: r.Unread, UnreadTruncated: r.UnreadTruncated, Unreadable: r.Unreadable})
		}
	}
	return b, replaced, nil
}

// manifestLimits are the limits a reader opens a snapshot with by default
// (reader.Limits), which a new manifest must keep to.
var manifestLimits = reader.Limits()

// refreshedRange is a member of extensions.swath.refreshed_ranges as a
// refresh writes it (reader.RefreshedRange reads it).
type refreshedRange struct {
	StartKey          []byte          `json:"start_key_base64"`
	EndKey            []byte          `json:"end_key_base64"`
	ListingStartedAt  jsontime.Time   `json:"listing_started_at"`
	ListingFinishedAt jsontime.Time   `json:"listing_finished_at"`
	Unread            []reader.Unread `json:"unread,omitempty"`
	UnreadTruncated   bool            `json:"unread_truncated,omitempty"`
	Unreadable        *int64          `json:"unreadable,omitempty"`
	// added: one of this call's ranges, not what it left of the base's.
	added bool
}

// partial reports whether r records places its read could not read.
func (r *refreshedRange) partial() bool {
	return len(r.Unread) > 0 || r.UnreadTruncated
}

// truncate records r's places by their count alone.
func (r *refreshedRange) truncate() {
	var n int64
	for _, u := range r.Unread {
		if u.Reason != reader.UnreadOtherDevice {
			n++
		}
	}
	r.Unread, r.UnreadTruncated, r.Unreadable = nil, true, &n
}

// readBack is m as bytes, read back as a reader reads it: refused, as
// ErrIncompatibleDataset, past the limits a reader applies by default, or
// when its extensions.swath would not read (reader.ParseMetadata).
func readBack(m seekparquet.Manifest) ([]byte, error) {
	b, err := seekparquet.MarshalManifest(m)
	if err != nil {
		return nil, fmt.Errorf("refresh: %w", err)
	}
	parsed, err := seekparquet.ParseManifest(b, manifestLimits)
	if err != nil {
		return nil, fmt.Errorf("%w: the new snapshot's manifest would not open: %w", ErrIncompatibleDataset, err)
	}
	if _, err := reader.ParseMetadata(seekparquet.Metadata{Key: parsed.Key, Version: parsed.Version, SchemaID: parsed.SchemaID,
		Parts: parsed.Parts, Extensions: parsed.Extensions, Manifest: b}); err != nil {
		return nil, fmt.Errorf("refresh: the new snapshot's extensions.swath would not read: %w", err)
	}
	return b, nil
}

// maxUnreadBytes bounds the bytes of the unread places a manifest lists,
// within the 1 MiB reader.Limits leaves for what is not a part. Tests
// lower it.
var maxUnreadBytes = 512 << 10

// refreshedExtensions is ext, the extensions of the new manifest as
// ReplaceSpans carried them from base's (whose metadata is m), with
// extensions.swath's published_at, written_by, refreshed_ranges (ranges)
// and initial_manifest_sha256 set, committed_object_bytes removed, and
// version reader.PartialMetadataVersion when a range is partial, else
// reader.MetadataVersion.
func refreshedExtensions(m reader.Metadata, ext json.RawMessage, ranges []refreshedRange, publishedAt time.Time) (json.RawMessage, error) {
	initial := m.InitialManifestSHA256
	if initial == nil {
		sum := sha256.Sum256(m.Manifest.Manifest)
		i := hex.EncodeToString(sum[:])
		initial = &i
	}
	version := reader.MetadataVersion
	if slices.ContainsFunc(ranges, func(r refreshedRange) bool { return r.partial() }) {
		version = reader.PartialMetadataVersion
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
		{"version", version},
		{"published_at", jsontime.Of(publishedAt)},
		{"written_by", buildinfo.Read()},
		{"refreshed_ranges", ranges},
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
// split, with its own window and the places its read could not read that
// leave out a key of what is kept (reader.Unread.Covers, by the key rule:
// local), or, for places it did not record, unread_truncated. Only a range
// a read walked supersedes them; a directory above it, restated by its
// lookup, proves its own keys and nothing under them. An added range
// records the places its read could not read. Past budget bytes of
// places listed (maxUnreadBytes less the listing's own), the walked range
// records their count alone, and then, if still past it, every range does.
func mergeRefreshed(old []reader.RefreshedRange, ranges []datedRange, local bool, budget int) []refreshedRange {
	var out []refreshedRange
	for _, o := range old {
		whole := keyRange{Start: o.StartKey, End: o.EndKey}
		pieces := []keyRange{whole}
		for _, r := range ranges {
			pieces = subtract(pieces, r.keyRange)
		}
		clipped := len(pieces) != 1 || !bytes.Equal(pieces[0].Start, whole.Start) || !bytes.Equal(pieces[0].End, whole.End)
		for _, p := range pieces {
			kept := refreshedRange{StartKey: p.Start, EndKey: p.End, ListingStartedAt: jsontime.Of(o.ListingStartedAt), ListingFinishedAt: jsontime.Of(o.ListingFinishedAt),
				UnreadTruncated: o.UnreadTruncated}
			// A piece holds part of the count, which it cannot tell, unless
			// the count is none: past the bound, only mounts.
			if o.UnreadTruncated && (!clipped || o.Unreadable != nil && *o.Unreadable == 0) {
				kept.Unreadable = o.Unreadable
			}
			for _, u := range o.Unread {
				if slices.ContainsFunc(coveredBy(u, local), p.overlaps) {
					kept.Unread = append(kept.Unread, u)
				}
			}
			out = append(out, kept)
		}
	}
	for _, r := range ranges {
		rec := r.recorded()
		out = append(out, refreshedRange{StartKey: rec.StartKey, EndKey: rec.EndKey, ListingStartedAt: jsontime.Of(rec.ListingStartedAt), ListingFinishedAt: jsontime.Of(rec.ListingFinishedAt),
			Unread: rec.Unread, UnreadTruncated: rec.UnreadTruncated, Unreadable: rec.Unreadable, added: true})
	}
	slices.SortFunc(out, func(a, b refreshedRange) int { return bytes.Compare(a.StartKey, b.StartKey) })

	for _, all := range []bool{false, true} {
		if unreadBytes(out) <= budget {
			break
		}
		for i := range out {
			if len(out[i].Unread) > 0 && (all || out[i].added) {
				out[i].truncate()
			}
		}
	}
	return out
}

// recorded is r as a snapshot records a range a refresh replaced
// (reader.RefreshedRange): its keys, its read's window, and the places
// its read could not read, or past the bound their count, unknown when it
// is a piece of a read whose count it cannot tell (gaps.countUnknown).
func (r datedRange) recorded() reader.RefreshedRange {
	out := reader.RefreshedRange{StartKey: r.Start, EndKey: r.End, ListingStartedAt: r.Started, ListingFinishedAt: r.Finished, Unread: r.gaps.list}
	if r.gaps.truncated {
		count := r.gaps.count
		out.Unread, out.UnreadTruncated, out.Unreadable = nil, true, &count
		if r.gaps.countUnknown {
			out.Unreadable = nil
		}
	}
	return out
}

// coveredBy are the key ranges of what u leaves out (reader.Unread.Covers):
// on a local tree, the name of a directory without its "/" and every key
// that begins with its directory key; on an object store, every key that
// begins with u's.
func coveredBy(u reader.Unread, local bool) []keyRange {
	if !local {
		return []keyRange{prefixRange(string(u.Key))}
	}
	dir := strings.TrimSuffix(string(u.Key), "/")
	return []keyRange{exactRange(dir), prefixRange(dir + "/")}
}

// unreadBytes is about the bytes rs's unread places take in a manifest.
func unreadBytes(rs []refreshedRange) int {
	n := 0
	for _, r := range rs {
		for _, u := range r.Unread {
			n += places.Bytes(u)
		}
	}
	return n
}

// subtract is pieces less the keys of r.
func subtract(pieces []keyRange, r keyRange) []keyRange {
	var out []keyRange
	for _, p := range pieces {
		if !p.overlaps(r) {
			out = append(out, p)
			continue
		}
		if bytes.Compare(p.Start, r.Start) < 0 {
			out = append(out, keyRange{Start: p.Start, End: r.Start})
		}
		if bytes.Compare(r.End, p.End) < 0 {
			out = append(out, keyRange{Start: r.End, End: p.End})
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
