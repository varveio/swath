// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package view

import (
	"bytes"
	"fmt"
	"slices"
	"sort"
	"strings"
	"unicode/utf8"

	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
)

// Gaps is what an inventory records of the places its reads could not
// read that bear on a question (Inventory.Gaps).
type Gaps struct {
	// Unread are the places a partial refreshed range records that leave
	// out a key of the question, and those the listing records
	// (reader.Coverage.Unread) that leave out a key of it no refreshed
	// range holds, in key order, each once, with its class as the Reason:
	// a place at or under the question's key, and one above it whose
	// subtree holds it (a directory "a/" for a question about "a/b/").
	// Such a place leaves out only keys of the range that records it
	// (reader.RefreshedRange), or the listing's outside every range: a
	// later read that restated a key proves it, whatever an earlier read
	// could not read above it.
	Unread []listing.Unread
	// Unlocated reports that the question also reads keys whose missing
	// entries the inventory records by a count alone, or not at all: keys
	// of the listing outside every refreshed range, unless its coverage
	// records it complete, with zero unreadable entries, at the end of its
	// scope, or records the place of each it could not read
	// (reader.Coverage.Located); or keys
	// of a refreshed range whose places were too many to record
	// (reader.RefreshedRange.UnreadTruncated), unless it counts 0 entries
	// it could not read (Unreadable): then they were all directories on
	// another device (UnlocatedOtherDevice). Filters and exclusions are no
	// unread places (Excluded lists the exclusions); either leaves
	// Evidence.Unlocated nil. Nor is what a store's report may
	// lack in a dataset made from one (reader.Coverage.Consistency): no read
	// failed there, and Evidence.Unlocated is nil for it.
	Unlocated bool
	// UnlocatedOtherDevice reports that the question reads keys of a
	// refreshed range whose places were too many to record and were all
	// directories on another device (reader.UnreadOtherDevice): the range
	// read every entry it could reach, but which of its keys lie under such
	// a directory is not recorded, so the inventory proves none of them;
	// or keys of the listing outside every refreshed range, when the
	// listing records its own places so (reader.Coverage.UnreadTruncated,
	// Unreadable 0). A question that reads keys of both kinds has both set.
	UnlocatedOtherDevice bool
	// Excluded are the keys the listing left out by design
	// (reader.Coverage.Exclusions, among them the listing's own output
	// directory, OwnOutputExclusions) that bear on the question, in key
	// order, as the listing records them: an excluded directory's key ends
	// in "/" and leaves out its name and every key under it. They are no
	// unread places and none is counted as unreadable, but the inventory
	// proves nothing at or under one: no refreshed range can hold it (a
	// refresh over it is refused). An exclusion other than the listing's
	// own output also leaves Coverage.Located false.
	Excluded [][]byte
}

// Gaps reports the places the inventory's reads could not read that bear
// on what is at or under key, with subtree, or on key's names alone (a
// Lookup's question) without: the places its refreshed ranges record,
// and whether the question reads keys where it records no places but may
// lack entries (Gaps.Unlocated). It reads nothing but the manifest. The
// key has a Lookup's form, or with subtree a Walk prefix's (empty for the
// whole inventory; on a local one a directory's key, ending in "/"):
// another is listing.ErrInvalidRequest, and one outside the inventory's
// scope listing.ErrOutOfScope.
func (inv *Inventory) Gaps(key []byte, subtree bool) (Gaps, error) {
	check := inv.checkKey
	if subtree {
		check = inv.checkPrefix
	}
	if err := check(key); err != nil {
		return Gaps{}, err
	}
	if !inv.inScope(key) {
		return Gaps{}, errOutOfScope
	}

	located, t := inv.gapsIn(inv.question(key, subtree))
	g := Gaps{Unlocated: t.unread || (inv.listingUnread && !inv.refreshedHolds(key, subtree)), UnlocatedOtherDevice: t.otherDevice}
	for _, u := range located {
		g.Unread = append(g.Unread, listing.Unread{Key: bytes.Clone(u.Key), Reason: reasonClass(u.Reason)})
	}
	for _, q := range inv.question(key, subtree) {
		for _, x := range inv.excluded {
			if slices.ContainsFunc(x.ranges, func(r keyRange) bool { return overlaps(r, q) }) &&
				!slices.ContainsFunc(g.Excluded, func(k []byte) bool { return bytes.Equal(k, x.key) }) {
				g.Excluded = append(g.Excluded, bytes.Clone(x.key))
			}
		}
	}
	slices.SortFunc(g.Excluded, bytes.Compare)
	return g, nil
}

// exclusion is a key the listing left out by design and the keys it
// leaves out (excludedOf).
type exclusion struct {
	key    []byte
	ranges []keyRange
}

// excludedOf are the listing's exclusions: a key, and every key under it
// as a directory's, its name without the "/" among them; one whose name was not UTF-8
// (written with U+FFFD) every key that begins with the bytes before it,
// wherever its original bytes could lie.
func excludedOf(c *reader.Coverage) []exclusion {
	if c == nil {
		return nil
	}
	var out []exclusion
	for _, x := range c.Exclusions {
		k := []byte(x)
		var rs []keyRange
		switch i := strings.IndexRune(x, utf8.RuneError); {
		case i >= 0:
			rs = []keyRange{prefixRange(k[:i])}
		case strings.HasSuffix(x, "/"):
			dir := k[:len(k)-1]
			rs = []keyRange{exactRange(dir), prefixRange(k)}
		default: // an entry not known to be a directory may be one
			rs = []keyRange{exactRange(k), prefixRange(append(bytes.Clone(k), '/'))}
		}
		out = append(out, exclusion{key: k, ranges: rs})
	}
	return out
}

// question are the key ranges of a question about key: every key that
// begins with it, with subtree, else its names.
func (inv *Inventory) question(key []byte, subtree bool) []keyRange {
	if subtree {
		return []keyRange{prefixRange(key)}
	}
	return inv.nameRanges(key)
}

// truncation says which ranges of unrecorded places (UnreadTruncated) a
// question reads keys of: unread, one whose Unreadable count is not a
// known 0, which may have entries it could not read; otherDevice, one
// whose count is a known 0, whose places were all directories on another
// device. Each is reported whatever the other.
type truncation struct {
	unread, otherDevice bool
}

// any reports whether the question reads a key of such a range: no key
// of one is proven.
func (t truncation) any() bool { return t.unread || t.otherDevice }

// gapsIn are the places the refreshed ranges record that leave out a key
// of qs, and those the listing records (reader.Coverage.Unread) that
// leave out a key of qs no refreshed range holds, each once, in key
// order, and the ranges of unrecorded places that hold a key of qs, the
// listing's own when it records its mounts by a count alone
// (initialMounts) and a key of qs lies outside every refreshed range.
func (inv *Inventory) gapsIn(qs []keyRange) (located []reader.Unread, t truncation) {
	if !inv.partial && len(inv.initial) == 0 && !inv.initialMounts {
		return nil, t
	}
	for _, q := range qs {
		first := sort.Search(len(inv.refreshed), func(i int) bool { return bytes.Compare(inv.refreshed[i].EndKey, q.start) > 0 })
		for i := first; i < len(inv.refreshed); i++ {
			r := &inv.refreshed[i]
			if q.end != nil && bytes.Compare(r.StartKey, q.end) >= 0 {
				break
			}
			if r.UnreadTruncated {
				zero := inv.rows.model == reader.EntryLocal && r.Unreadable != nil && *r.Unreadable == 0
				t.otherDevice = t.otherDevice || zero
				t.unread = t.unread || !zero
			}
			held := intersect(q, keyRange{start: r.StartKey, end: r.EndKey})
			for _, u := range r.Unread {
				if inv.leavesOut(u, held) {
					located = append(located, u)
				}
			}
		}
	}
	// The listing's own places leave out the keys no refreshed range
	// holds: a range proves its own keys, whatever the listing could not
	// read above or around them.
	for _, q := range qs {
		pieces := inv.outsideRefreshed(q)
		t.otherDevice = t.otherDevice || inv.initialMounts && len(pieces) > 0
		for _, piece := range pieces {
			for _, u := range inv.initial {
				if inv.leavesOut(u, piece) {
					located = append(located, u)
				}
			}
		}
	}
	sort.Slice(located, func(i, j int) bool { return bytes.Compare(located[i].Key, located[j].Key) < 0 })
	located = compactUnread(located)
	return located, t
}

// leavesOut reports whether u leaves out a key of q
// (reader.Unread.Covers).
func (inv *Inventory) leavesOut(u reader.Unread, q keyRange) bool {
	covered := []keyRange{prefixRange(u.Key)}
	if inv.rows.hierarchical() {
		dir := bytes.TrimSuffix(u.Key, []byte("/"))
		covered = []keyRange{exactRange(dir), prefixRange(append(bytes.Clone(dir), '/'))}
	}
	for _, c := range covered {
		if overlaps(c, q) {
			return true
		}
	}
	return false
}

// intersect is the keys a and b share; empty when they share none.
func intersect(a, b keyRange) keyRange {
	out := a
	if bytes.Compare(b.start, out.start) > 0 {
		out.start = b.start
	}
	if out.end == nil || b.end != nil && bytes.Compare(b.end, out.end) < 0 {
		out.end = b.end
	}
	return out
}

// overlaps reports whether a and b share a key.
func overlaps(a, b keyRange) bool {
	return (b.end == nil || bytes.Compare(a.start, b.end) < 0) && (a.end == nil || bytes.Compare(b.start, a.end) < 0)
}

// compactUnread is us, in key order, with each key once.
func compactUnread(us []reader.Unread) []reader.Unread {
	out := us[:0]
	for _, u := range us {
		if len(out) == 0 || !bytes.Equal(out[len(out)-1].Key, u.Key) {
			out = append(out, u)
		}
	}
	return out
}

// reasonClass is the error of package listing's class a manifest's reason
// stands for; one of no class for a reason this build does not know.
func reasonClass(r reader.UnreadReason) error {
	class := map[reader.UnreadReason]error{
		reader.UnreadPermissionDenied: listing.ErrAuth,
		reader.UnreadIOError:          listing.ErrUnavailable,
		reader.UnreadNotDirectory:     listing.ErrNotDirectory,
		reader.UnreadUnsupported:      listing.ErrUnsupported,
		reader.UnreadOtherDevice:      listing.ErrOtherDevice,
	}[r]
	if class == nil {
		return fmt.Errorf("view: a read could not read the key (%s)", r)
	}
	return fmt.Errorf("%w: a read could not read the key (%s)", class, r)
}

// unreadAt are the places that leave out keys of a walk of prefix, as a
// walk hands them on: a place above the prefix is the prefix's own.
func (inv *Inventory) unreadAt(prefix []byte) []listing.Unread {
	located, _ := inv.gapsIn([]keyRange{prefixRange(prefix)})
	var out []listing.Unread
	for _, u := range located {
		key := u.Key
		if !bytes.HasPrefix(key, prefix) {
			key = prefix
		}
		if len(out) > 0 && bytes.Equal(out[len(out)-1].Key, key) {
			continue
		}
		out = append(out, listing.Unread{Key: bytes.Clone(key), Reason: reasonClass(u.Reason)})
	}
	return out
}
