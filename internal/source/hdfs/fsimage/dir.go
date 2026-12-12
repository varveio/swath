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
func DecodeDirEntry(rec []byte, e *DirEntry) error {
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
			k, err = consumeRepeatedVarint(m, num, typ, b, math.MaxUint64, func(v uint64) {
				e.Children = append(e.Children, v)
			})
		case 3:
			k, err = consumeRepeatedVarint(m, num, typ, b, math.MaxUint32, func(v uint64) {
				e.RefChildren = append(e.RefChildren, uint32(v))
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

// Directories decodes every DirEntry in INODE_DIR in file order. fn's entry
// is reused; see DirEntry. It stops at the first error.
func (im *Image) Directories(ctx context.Context, fn func(*DirEntry) error) error {
	return im.DirectoriesIn(ctx, im.top[SectionINodeDir], fn)
}

// DirectoriesIn decodes the entries of one window: the INODE_DIR section or
// one of DirSubsections. Windows are independent and may be decoded
// concurrently.
func (im *Image) DirectoriesIn(ctx context.Context, s Section, fn func(*DirEntry) error) error {
	if _, err := im.window(SectionINodeDir, s); err != nil {
		return err
	}
	st, err := im.open(s)
	if err != nil {
		return err
	}
	defer st.close()
	var e DirEntry
	return st.records(ctx, func(rec []byte, i uint64) error {
		if err := DecodeDirEntry(rec, &e); err != nil {
			return &recordErr{section: s.Name, index: i, err: err}
		}
		return fn(&e)
	})
}

// Reference is one INodeReferenceSection.INodeReference. Hadoop builds a
// DstReference when DstSnapshotID is present and a WithName reference
// otherwise; both point at ReferredID through a shared WithCount. Name is a
// WithName's recorded local name, aliasing the decoder's buffer; a
// DstReference takes its name from the referred inode.
type Reference struct {
	ReferredID     uint64
	Name           []byte
	HasDstSnapshot bool
	DstSnapshotID  uint32
	LastSnapshotID uint32
}

// DecodeReference decodes one INodeReference message into r.
func DecodeReference(rec []byte, r *Reference) error {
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
		case 2:
			r.Name, k, err = consumeBytes(m, num, typ, b)
		case 3:
			r.DstSnapshotID, k, err = consumeUint32(m, num, typ, b)
			r.HasDstSnapshot = true
		case 4:
			r.LastSnapshotID, k, err = consumeUint32(m, num, typ, b)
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
	s, ok := im.top[SectionINodeReference]
	if !ok {
		return nil
	}
	st, err := im.open(s)
	if err != nil {
		return err
	}
	defer st.close()
	var r Reference
	return st.records(ctx, func(rec []byte, i uint64) error {
		if i > math.MaxUint32 {
			return formatErr("INODE_REFERENCE holds more than 2^32 entries")
		}
		if err := DecodeReference(rec, &r); err != nil {
			return &recordErr{section: s.Name, index: i, err: err}
		}
		return fn(uint32(i), &r)
	})
}
