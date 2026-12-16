// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage

import (
	"context"
	"io"
	"math"
)

// Type is INodeSection.INode.Type.
type Type uint8

// The inode types.
const (
	TypeFile      Type = 1
	TypeDirectory Type = 2
	TypeSymlink   Type = 3
)

func (t Type) String() string {
	switch t {
	case TypeFile:
		return "FILE"
	case TypeDirectory:
		return "DIRECTORY"
	case TypeSymlink:
		return "SYMLINK"
	}
	return "INVALID"
}

// Permission is the packed fixed64 permission of an inode
// (INodeWithAdditionalFields.PermissionStatusFormat), from the low bit:
//
//	bits  0-15  mode: FsPermission.toShort, rwx for user, group and other
//	            in bits 8-0 and the sticky bit 9
//	bits 16-39  group string id
//	bits 40-63  user string id
//
// Hadoop 2.7 wrote the same layout from its own deduplicated table. An id of
// zero means no name. Resolve ids with StringTable.User and
// StringTable.Group, which apply the table's maskBits.
type Permission uint64

// User is the user string id.
func (p Permission) User() uint32 { return uint32(p >> 40) }

// Group is the group string id.
func (p Permission) Group() uint32 { return uint32(p>>16) & (1<<24 - 1) }

// Mode is the 16-bit permission short.
func (p Permission) Mode() uint16 { return uint16(p) }

// INode is what the importer reads of one INodeSection.INode record; the
// other fields (quotas, ACLs, xattrs, policies, preferred block size) are
// skipped. Fields of the other types are zero. Name and Target alias the
// record bytes: from INodes they are valid only until the callback
// returns, from DecodeINode while the record is.
type INode struct {
	ID   uint64
	Type Type
	// Name is the raw local name, in no particular encoding; empty for root.
	Name []byte
	Perm Permission
	// ModTime and AccessTime are milliseconds since the Unix epoch. A
	// directory has no access time.
	ModTime    int64
	AccessTime int64

	// Replication is a contiguous file's replication; zero when striped.
	Replication uint32
	// Blocks counts the file's blocks and Length sums their numBytes, the
	// logical file length (a striped block group's numBytes is its data
	// length). For a file under construction the last block's numBytes is
	// what the NameNode recorded at the checkpoint.
	Blocks            int
	Length            int64
	UnderConstruction bool
	// Striped reports an erasure-coded file: blockType STRIPED, with the
	// erasureCodingPolicyID that makes Hadoop load it so (DecodeINode
	// requires both or neither).
	Striped bool

	// Target is a symlink's raw target.
	Target []byte
}

// DecodeINode decodes one INode message (the bytes of a record, without its
// length prefix) into n, overwriting all of n. It is pure and safe to call
// concurrently on distinct n.
func DecodeINode(rec []byte, n *INode) error {
	*n = INode{}
	const m = "INode"
	var haveType, haveID, haveFile, haveDir, haveLink bool
	b := rec
	for len(b) > 0 {
		num, typ, k, err := consumeTag(m, b)
		if err != nil {
			return err
		}
		b = b[k:]
		switch num {
		case 1:
			var v uint32
			v, k, err = consumeUint32(m, num, typ, b)
			if err == nil && (v < uint32(TypeFile) || v > uint32(TypeSymlink)) {
				err = formatErr("%s: unknown type %d", m, v)
			}
			n.Type, haveType = Type(v), true
		case 2:
			n.ID, k, err = consumeVarint(m, num, typ, b)
			haveID = true
		case 3:
			n.Name, k, err = consumeBytes(m, num, typ, b)
		case 4, 5, 6:
			// Hadoop writes one; a second would merge into the first.
			if haveFile && num == 4 || haveDir && num == 5 || haveLink && num == 6 {
				return formatErr("%s field %d repeated", m, num)
			}
			var v []byte
			if v, k, err = consumeBytes(m, num, typ, b); err == nil {
				switch num {
				case 4:
					err, haveFile = decodeFile(v, n), true
				case 5:
					err, haveDir = decodeDirectory(v, n), true
				case 6:
					err, haveLink = decodeSymlink(v, n), true
				}
			}
		default:
			k, err = skip(m, num, typ, b)
		}
		if err != nil {
			return err
		}
		b = b[k:]
	}
	if !haveType || !haveID {
		return formatErr("%s lacks its type or id", m)
	}
	if haveFile != (n.Type == TypeFile) || haveDir != (n.Type == TypeDirectory) || haveLink != (n.Type == TypeSymlink) {
		return formatErr("%s of type %s: sub-messages file=%t directory=%t symlink=%t", m, n.Type, haveFile, haveDir, haveLink)
	}
	return nil
}

func decodeFile(b []byte, n *INode) error {
	const m = "INodeFile"
	var blockType uint32 // BlockTypeProto: CONTIGUOUS 0, STRIPED 1
	var hasPolicy bool
	for len(b) > 0 {
		num, typ, k, err := consumeTag(m, b)
		if err != nil {
			return err
		}
		b = b[k:]
		var v uint64
		switch num {
		case 1:
			n.Replication, k, err = consumeUint32(m, num, typ, b)
		case 2:
			v, k, err = consumeVarint(m, num, typ, b)
			n.ModTime = int64(v)
		case 3:
			v, k, err = consumeVarint(m, num, typ, b)
			n.AccessTime = int64(v)
		case 5:
			v, k, err = consumeFixed64(m, num, typ, b)
			n.Perm = Permission(v)
		case 6:
			var blk []byte
			if blk, k, err = consumeBytes(m, num, typ, b); err == nil {
				err = addBlock(blk, n)
			}
		case 7:
			_, k, err = consumeBytes(m, num, typ, b)
			n.UnderConstruction = true
		case 11:
			blockType, k, err = consumeUint32(m, num, typ, b)
			if err == nil && blockType > 1 {
				err = formatErr("%s: unknown block type %d", m, blockType)
			}
		case 12:
			_, k, err = consumeUint32(m, num, typ, b)
			hasPolicy = true
		default:
			k, err = skip(m, num, typ, b)
		}
		if err != nil {
			return err
		}
		b = b[k:]
	}
	if hasPolicy != (blockType == 1) {
		return formatErr("%s: erasure coding policy present=%t with block type %d", m, hasPolicy, blockType)
	}
	if n.Striped = hasPolicy; n.Striped {
		n.Replication = 0 // as Hadoop's loader, which reads none for a striped file
	}
	return nil
}

// addBlock decodes one BlockProto and adds its numBytes to n.Length.
func addBlock(b []byte, n *INode) error {
	const m = "BlockProto"
	var haveID, haveGen bool
	var size uint64
	for len(b) > 0 {
		num, typ, k, err := consumeTag(m, b)
		if err != nil {
			return err
		}
		b = b[k:]
		switch num {
		case 1:
			_, k, err = consumeVarint(m, num, typ, b)
			haveID = true
		case 2:
			_, k, err = consumeVarint(m, num, typ, b)
			haveGen = true
		case 3:
			size, k, err = consumeVarint(m, num, typ, b)
		default:
			k, err = skip(m, num, typ, b)
		}
		if err != nil {
			return err
		}
		b = b[k:]
	}
	if !haveID || !haveGen {
		return formatErr("%s lacks blockId or genStamp", m)
	}
	if size > math.MaxInt64 || int64(size) > math.MaxInt64-n.Length {
		return formatErr("%s: file length overflows int64", m)
	}
	n.Length += int64(size)
	n.Blocks++
	return nil
}

func decodeDirectory(b []byte, n *INode) error {
	const m = "INodeDirectory"
	for len(b) > 0 {
		num, typ, k, err := consumeTag(m, b)
		if err != nil {
			return err
		}
		b = b[k:]
		var v uint64
		switch num {
		case 1:
			v, k, err = consumeVarint(m, num, typ, b)
			n.ModTime = int64(v)
		case 4:
			v, k, err = consumeFixed64(m, num, typ, b)
			n.Perm = Permission(v)
		default:
			k, err = skip(m, num, typ, b)
		}
		if err != nil {
			return err
		}
		b = b[k:]
	}
	return nil
}

func decodeSymlink(b []byte, n *INode) error {
	const m = "INodeSymlink"
	for len(b) > 0 {
		num, typ, k, err := consumeTag(m, b)
		if err != nil {
			return err
		}
		b = b[k:]
		var v uint64
		switch num {
		case 1:
			v, k, err = consumeFixed64(m, num, typ, b)
			n.Perm = Permission(v)
		case 2:
			n.Target, k, err = consumeBytes(m, num, typ, b)
		case 3:
			v, k, err = consumeVarint(m, num, typ, b)
			n.ModTime = int64(v)
		case 4:
			v, k, err = consumeVarint(m, num, typ, b)
			n.AccessTime = int64(v)
		default:
			k, err = skip(m, num, typ, b)
		}
		if err != nil {
			return err
		}
		b = b[k:]
	}
	return nil
}

// INodeHeader is the INodeSection message that opens INODE.
type INodeHeader struct {
	LastID uint64 // lastInodeId
	Count  uint64 // numInodes: what Hadoop counted in its inode map, root included
}

// INodeHeader decodes the INodeSection message that opens INODE.
func (im *Image) INodeHeader() (INodeHeader, error) {
	st, err := im.open(im.top[SectionINode])
	if err != nil {
		return INodeHeader{}, err
	}
	defer st.close()
	return st.inodeHeader()
}

// inodeHeader reads the INodeSection header that opens INODE.
func (st *stream) inodeHeader() (INodeHeader, error) {
	rec, err := st.next(nil)
	if err == io.EOF {
		return INodeHeader{}, formatErr("section %s: missing header", st.name)
	}
	if err != nil {
		return INodeHeader{}, err
	}
	return decodeINodeHeader(rec)
}

func decodeINodeHeader(b []byte) (INodeHeader, error) {
	const m = "INodeSection"
	var h INodeHeader
	for len(b) > 0 {
		num, typ, k, err := consumeTag(m, b)
		if err != nil {
			return h, err
		}
		b = b[k:]
		switch num {
		case 1:
			h.LastID, k, err = consumeVarint(m, num, typ, b)
		case 2:
			h.Count, k, err = consumeVarint(m, num, typ, b)
		default:
			k, err = skip(m, num, typ, b)
		}
		if err != nil {
			return h, err
		}
		b = b[k:]
	}
	return h, nil
}

// INodes decodes every inode in INODE in file order, root included, and
// checks the count against the header's numInodes. fn's INode is reused:
// see INode for what stays valid. It stops at the first error.
func (im *Image) INodes(ctx context.Context, fn func(*INode) error) error {
	st, err := im.open(im.top[SectionINode])
	if err != nil {
		return err
	}
	defer st.close()
	h, err := st.inodeHeader()
	if err != nil {
		return err
	}
	var n INode
	var got uint64
	err = st.records(ctx, func(rec []byte, i uint64) error {
		if i >= h.Count {
			return tooManyINodes(h.Count)
		}
		if err := DecodeINode(rec, &n); err != nil {
			return &recordErr{section: st.name, index: i, err: err}
		}
		got++
		return fn(&n)
	})
	if err != nil {
		return err
	}
	if got != h.Count {
		return formatErr("INODE holds %d inodes; its header says %d", got, h.Count)
	}
	return nil
}

// tooManyINodes refuses an INODE record past the count its header gives,
// before it is held.
func tooManyINodes(count uint64) error {
	return formatErr("INODE holds more than the %d inodes its header says", count)
}
