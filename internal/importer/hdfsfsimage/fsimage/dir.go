// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage

import (
	"context"
	"math"
)

// DirEntry is one INodeDirectorySection.DirEntry: a directory's current
// children (Snapshot.CURRENT_STATE_ID), as Hadoop saves them. Children are
// inode IDs; RefChildren index the INODE_REFERENCE section, whose entries
// stand in for children moved by a rename under a snapshot. Hadoop keeps
// each list in its name order but records no order across the two lists.
// A directory without children has no entry. The slices alias the decoder's
// buffers: they are valid only until the callback returns or the next
// DecodeDirEntry into e.
type DirEntry struct {
	Parent      uint64
	Children    []uint64
	RefChildren []uint32
}

// DecodeDirEntry decodes one DirEntry message into e, reusing e's slices.
// Both packed and unpacked encodings of the repeated fields are accepted.
// A record of more than maxChildren children or maxRefChildren reference
// children is refused (ErrLimit) at the first one past the bound: a packed
// run of one-byte varints would otherwise take 8 bytes a child (4 a
// reference) for each byte of the record.
func DecodeDirEntry(rec []byte, e *DirEntry, maxChildren, maxRefChildren int) error {
	const m = "DirEntry"
	e.Parent = 0
	e.Children = e.Children[:0]
	e.RefChildren = e.RefChildren[:0]
	var haveParent bool
	b := rec
	for len(b) > 0 {
		num, typ, k, err := consumeTag(m, b)
		if err != nil {
			return err
		}
		b = b[k:]
		switch num {
		case 1:
			e.Parent, k, err = consumeVarint(m, num, typ, b)
			haveParent = true
		case 2:
			k, err = consumeRepeatedVarint(m, num, typ, b, math.MaxUint64, func(v uint64) error {
				if len(e.Children) >= maxChildren {
					return limitErr("%s holds more than %d children", m, maxChildren)
				}
				e.Children = append(e.Children, v)
				return nil
			})
		case 3:
			k, err = consumeRepeatedVarint(m, num, typ, b, math.MaxUint32, func(v uint64) error {
				if len(e.RefChildren) >= maxRefChildren {
					return limitErr("%s holds more than %d reference children", m, maxRefChildren)
				}
				e.RefChildren = append(e.RefChildren, uint32(v))
				return nil
			})
		default:
			k, err = skip(m, num, typ, b)
		}
		if err != nil {
			return err
		}
		b = b[k:]
	}
	if !haveParent {
		return formatErr("%s lacks its parent", m)
	}
	return nil
}

// Directories decodes every DirEntry in INODE_DIR in file order, each
// bounded as DecodeDirEntry bounds it. fn's entry is reused; see DirEntry.
// It stops at the first error.
func (im *Image) Directories(ctx context.Context, maxChildren, maxRefChildren int, fn func(*DirEntry) error) error {
	var e DirEntry
	return im.eachRecord(ctx, SectionINodeDir, func(rec []byte, i uint64) error {
		if err := DecodeDirEntry(rec, &e, maxChildren, maxRefChildren); err != nil {
			return &recordErr{section: SectionINodeDir, index: i, err: err}
		}
		return fn(&e)
	})
}

// Reference is one INodeReferenceSection.INodeReference. Hadoop builds a
// DstReference when a dstSnapshotId is present (HasDstSnapshot) and a
// WithName reference otherwise; both point at ReferredID through a shared
// WithCount. A DstReference takes its name from the referred inode; a
// WithName's own name, and the snapshot IDs, are skipped.
type Reference struct {
	ReferredID     uint64
	HasDstSnapshot bool
}

// decodeReference decodes one INodeReference message into r.
func decodeReference(rec []byte, r *Reference) error {
	const m = "INodeReference"
	*r = Reference{}
	var haveReferred bool
	b := rec
	for len(b) > 0 {
		num, typ, k, err := consumeTag(m, b)
		if err != nil {
			return err
		}
		b = b[k:]
		switch num {
		case 1:
			r.ReferredID, k, err = consumeVarint(m, num, typ, b)
			haveReferred = true
		case 3:
			_, k, err = consumeUint32(m, num, typ, b)
			r.HasDstSnapshot = true
		default:
			k, err = skip(m, num, typ, b)
		}
		if err != nil {
			return err
		}
		b = b[k:]
	}
	if !haveReferred {
		return formatErr("%s lacks its referredId", m)
	}
	return nil
}

// References decodes INODE_REFERENCE in file order; index is the entry's
// position, the value DirEntry.RefChildren and snapshot diffs use. An image
// without the section has no references. fn's Reference is reused.
func (im *Image) References(ctx context.Context, fn func(index uint32, r *Reference) error) error {
	if _, ok := im.top[SectionINodeReference]; !ok {
		return nil
	}
	var r Reference
	return im.eachRecord(ctx, SectionINodeReference, func(rec []byte, i uint64) error {
		if i > math.MaxUint32 {
			return formatErr("INODE_REFERENCE holds more than 2^32 entries")
		}
		if err := decodeReference(rec, &r); err != nil {
			return &recordErr{section: SectionINodeReference, index: i, err: err}
		}
		return fn(uint32(i), &r)
	})
}
