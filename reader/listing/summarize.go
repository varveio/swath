// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package listing

import "time"

// Target is one thing an inventory's Summarize counts: the entry at
// exactly Key, or, with Subtree, every entry whose key begins with Key,
// Key's own included. An object at exactly "a/" and everything under "a/"
// are different targets. In an object store's inventory a subtree's Key is
// any key prefix; in a local one it is empty, for the root, or a
// directory's key.
type Target struct {
	// Key is the target's key.
	Key []byte
	// Subtree selects every entry at or under Key instead of exactly Key.
	Subtree bool
}

// SummaryOptions say what to count, and how to split it.
type SummaryOptions struct {
	// Kinds are the kinds counted. Empty counts files and objects
	// (KindFile and KindObject); name the kinds to count others, such as
	// KindDir for directories' own sizes. KindPrefix is never counted.
	Kinds []Kind
	// Split also divides each target's totals into groups.
	Split Split
	// OmitNewest leaves every Newest nil, in Totals and in Groups, and
	// the count of a target's entries reads no LastModified to find it:
	// a caller that does not use Newest saves reading that column, and
	// a fault in the column, which a read of it refuses, then goes
	// unseen. A target's own entry, its Self, is still read whole,
	// LastModified included.
	OmitNewest bool
	// CountFolderMarkers fills every FolderMarkers, in Totals and in
	// Groups. An object inventory's count of a target's entries then also
	// reads its keys as values: it decodes every page of keys under its
	// subtree targets, also where earlier reads of the open inventory
	// checked their order and the count would read none, and looks at
	// the key of each entry of size 0. Keys are most often a listing's
	// widest column, so the option is off by default. A local inventory, which has no folder
	// marker, reads nothing more.
	CountFolderMarkers bool
	// SkipKeyCheck counts the entries under an inventory's subtree targets
	// without reading their keys to check them. By default the count reads
	// every key under the targets that no earlier read of the open
	// inventory has checked, and fails when they are out of order; it needs
	// none of them for a total, and where keys compress badly they can be
	// most of the bytes it reads. Without that read the totals are those of the rows
	// between each target's first and last, found by the few keys read to
	// find them: right wherever the keys are in order, as the format
	// requires and swath writes them. A dataset that breaks that order can
	// then count an entry under a target that does not hold it, or miss one,
	// and nothing says so. The manifest, each part's footer and row counts,
	// the values read and the targets' own entries are checked as ever. A
	// dataset whose every key a read has checked, such as a Walk of all of
	// it or a Summarize of its root without this option, loses nothing;
	// reader.Dataset.CheckSchema reads only some of the keys.
	// CountFolderMarkers still reads the keys, as values: it sees each key's
	// last byte, and does not check their order.
	SkipKeyCheck bool
	// Workers is the most workers that count the entries under the subtree
	// targets at once, each decoding its own pages, so that it also bounds
	// the memory of the count; zero selects one for each processor
	// (GOMAXPROCS). A negative count is ErrInvalidRequest. The answer does
	// not depend on it.
	Workers int
}

// Split names the properties that divide a target's counted entries into
// groups. The zero Split asks for none.
type Split struct {
	// StorageClass groups by Entry.StorageClass. A local inventory has
	// none, so all its entries are in groups with no class.
	StorageClass bool
	// SizeBounds groups by size band, to tell how many entries and bytes
	// lie in each; nil or empty asks for no bands. The bounds are
	// positive and strictly ascending; others are ErrInvalidRequest.
	// Band 0 holds the sizes below SizeBounds[0], band i the sizes below
	// SizeBounds[i] and not below SizeBounds[i-1], and band
	// len(SizeBounds) the rest. A size equal to a bound is in the band
	// above it.
	SizeBounds []int64
}

// Group is the totals of one group of a target's counted entries.
type Group struct {
	// StorageClass is the group's class when the split names it; nil for
	// entries with none, and when it does not.
	StorageClass *string
	// SizeBand is the group's band when the split has bounds, -1 for
	// entries with no Size; zero when it has none.
	SizeBand int
	// Totals are the group's, by the rules of a target's.
	Totals
}

// Totals measure the counted entries of a set. Counts are one per
// directory entry, with no hard-link dedupe. A total that a counted entry
// cannot supply is nil, never a partial sum, and so is a sum that would
// overflow. Beside each byte total are the sum of the values the entries
// do supply, how many supply none, and whether that sum overflows.
type Totals struct {
	// Entries is the number of counted entries.
	Entries int64
	// Bytes is the sum of their Size; nil when one has no Size.
	Bytes *int64
	// KnownBytes is the sum of the Size of those that have one, and
	// equals Bytes when SizeMissing is 0. A Size of zero is a value. Nil
	// when every counted entry lacks a Size and there is at least one, or
	// when BytesOverflow; zero when none is counted.
	KnownBytes *int64
	// SizeMissing is the number of counted entries without a Size.
	SizeMissing int64
	// BytesOverflow says the sum of the sizes they have exceeds an int64,
	// which leaves Bytes and KnownBytes nil. It is not a missing value.
	BytesOverflow bool
	// AllocatedBytes is the sum of their AllocatedBytes; nil when one has
	// none, or on a tree inventory (EntryTree), which has no space on disk.
	AllocatedBytes *int64
	// KnownAllocatedBytes is the sum of the AllocatedBytes of those that
	// have it, as KnownBytes is of sizes: nil on a tree inventory
	// (EntryTree), when every counted entry lacks it and there is at least
	// one (as an object store's do), or when AllocatedOverflow; zero when
	// none is counted on a local or object inventory.
	KnownAllocatedBytes *int64
	// AllocatedMissing is the number of counted entries without
	// AllocatedBytes.
	AllocatedMissing int64
	// AllocatedOverflow says the sum of the AllocatedBytes they have
	// exceeds an int64, which leaves AllocatedBytes and
	// KnownAllocatedBytes nil.
	AllocatedOverflow bool
	// Newest is the latest of their LastModified; nil when one has none,
	// when none is counted, or under SummaryOptions.OmitNewest.
	Newest *time.Time
	// FolderMarkers is the number of counted entries that are folder
	// markers, the empty objects that object-store tools write to make a
	// folder appear: objects (KindObject) whose key ends in "/" and whose
	// Size is 0. An entry without a Size is none. A target's own entry,
	// at exactly its Key, is counted here when it is one, as it is in
	// Entries. A local inventory's keys that end in "/" are directories,
	// so its count is 0. Zero unless SummaryOptions.CountFolderMarkers.
	FolderMarkers int64
}

// TargetSummary is one target's answer. It says what the target's key
// itself is, so that zero counted entries tells an empty directory from a
// symbolic link, an absent key and an unknown one, and whether its totals
// cover everything at or under it.
type TargetSummary struct {
	// State is what is at exactly the target's Key, as Lookup answers it.
	State LookupState
	// Self is the entry at exactly Key when State is LookupPresent.
	Self *Entry
	// Reason says why State is LookupUnknown, as LookupResult.Reason does.
	Reason error
	// Totals count the target's entries of SummaryOptions.Kinds. An entry
	// counts toward every target that holds it, so overlapping targets are
	// each counted in full. Where the target is not Complete, the totals
	// cover only what was read.
	Totals
	// Groups are Totals divided as SummaryOptions.Split asks. Every
	// counted entry is in exactly one group, and a group with no entry is
	// left out. They are ordered by StorageClass, nil first and then by
	// bytes, then by SizeBand ascending. Nil with a zero Split.
	//
	// The groups recombine to Totals: their entries add; their bytes and
	// allocated bytes add, nil when any group's is nil or the sum
	// overflows; their known sums and missing counts add, and a known sum
	// overflows when any group's does or their sum does; their folder
	// markers add; and the newest change is the latest of theirs, nil when
	// any group's is nil.
	Groups []Group
	// Complete says every entry at or under the target was read: its own
	// entry's state is known (the root's, which is no entry, excepted) and
	// the inventory has no unlocated gap at or under it: none in its
	// listing, or later complete reads hold the target's keys
	// (Evidence.Unlocated).
	Complete bool
	// Evidence dates the oldest read that answers this target and says
	// what that answer can prove.
	Evidence Evidence
}
