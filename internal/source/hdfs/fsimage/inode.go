// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage

import (
	"context"
	"math"

	"google.golang.org/protobuf/encoding/protowire"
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

// BlockType is hdfs.proto BlockTypeProto.
type BlockType uint8

// The block layouts.
const (
	Contiguous BlockType = 0
	Striped    BlockType = 1
)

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

// INode is one INodeSection.INode record. Fields of the other types are
// zero. Name and Target alias the record bytes: from INodes and INodesIn
// they are valid only until the callback returns, from DecodeINode while
// the record is.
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
	Replication        uint32
	PreferredBlockSize uint64
	// Blocks counts the file's blocks and Length sums their numBytes, the
	// logical file length (a striped block group's numBytes is its data
	// length). For a file under construction the last block's numBytes is
	// what the NameNode recorded at the checkpoint.
	Blocks            int
	Length            int64
	UnderConstruction bool
	BlockType         BlockType
	// HasECPolicy reports an erasureCodingPolicyID, which is what makes
	// Hadoop load a file as striped; DecodeINode requires it to agree with
	// BlockType.
	HasECPolicy     bool
	ECPolicyID      uint32
	StoragePolicyID uint32

	// NSQuota and DSQuota are a directory's namespace and storage space
	// quotas. Hadoop always writes both, -1 for none; an absent one is 0,
	// as Hadoop's loader reads it.
	NSQuota       int64
	DSQuota       int64
	HasTypeQuotas bool

	// Target is a symlink's raw target.
	Target []byte

	// HasACL and HasXAttrs report the features; their contents are not
	// decoded. An encrypted file carries its encryption info as an xattr.
	HasACL    bool
	HasXAttrs bool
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
	if n.Type == TypeFile && n.HasECPolicy != (n.BlockType == Striped) {
		return formatErr("%s: erasure coding policy present=%t with block type %d", m, n.HasECPolicy, n.BlockType)
	}
	return nil
}

func decodeFile(b []byte, n *INode) error {
	const m = "INodeFile"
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
		case 4:
			n.PreferredBlockSize, k, err = consumeVarint(m, num, typ, b)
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
		case 8:
			_, k, err = consumeBytes(m, num, typ, b)
			n.HasACL = true
		case 9:
			_, k, err = consumeBytes(m, num, typ, b)
			n.HasXAttrs = true
		case 10:
			n.StoragePolicyID, k, err = consumeUint32(m, num, typ, b)
		case 11:
			var t uint32
			t, k, err = consumeUint32(m, num, typ, b)
			if err == nil && t > uint32(Striped) {
				err = formatErr("%s: unknown block type %d", m, t)
			}
			n.BlockType = BlockType(t)
		case 12:
			n.ECPolicyID, k, err = consumeUint32(m, num, typ, b)
			n.HasECPolicy = true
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
		case 2:
			v, k, err = consumeVarint(m, num, typ, b)
			n.NSQuota = int64(v)
		case 3:
			v, k, err = consumeVarint(m, num, typ, b)
			n.DSQuota = int64(v)
		case 4:
			v, k, err = consumeFixed64(m, num, typ, b)
			n.Perm = Permission(v)
		case 5:
			_, k, err = consumeBytes(m, num, typ, b)
			n.HasACL = true
		case 6:
			_, k, err = consumeBytes(m, num, typ, b)
			n.HasXAttrs = true
		case 7:
			_, k, err = consumeBytes(m, num, typ, b)
			n.HasTypeQuotas = true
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

// INodeSectionHeader decodes the INodeSection message that opens INODE.
// numInodes is what Hadoop counted in its inode map, root included.
func (im *Image) INodeSectionHeader() (lastInodeID, numInodes uint64, err error) {
	st, err := im.open(im.top[SectionINode])
	if err != nil {
		return 0, 0, err
	}
	defer st.close()
	return st.inodeHeader()
}

func decodeINodeHeader(b []byte) (last, num uint64, err error) {
	const m = "INodeSection"
	for len(b) > 0 {
		var n protowire.Number
		var typ protowire.Type
		var k int
		if n, typ, k, err = consumeTag(m, b); err != nil {
			return 0, 0, err
		}
		b = b[k:]
		switch n {
		case 1:
			last, k, err = consumeVarint(m, n, typ, b)
		case 2:
			num, k, err = consumeVarint(m, n, typ, b)
		default:
			k, err = skip(m, n, typ, b)
		}
		if err != nil {
			return 0, 0, err
		}
		b = b[k:]
	}
	return last, num, nil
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
	_, want, err := st.inodeHeader()
	if err != nil {
		return err
	}
	got, err := inodes(ctx, st, fn)
	if err != nil {
		return err
	}
	if got != want {
		return formatErr("INODE holds %d inodes; its header says %d", got, want)
	}
	return nil
}

// INodesIn decodes the inodes of one window: the INODE section or one of
// INodeSubsections. Windows are independent and may be decoded
// concurrently; the window holding the section start checks and skips the
// header. The caller checks the windows' total against INodeSectionHeader.
func (im *Image) INodesIn(ctx context.Context, s Section, fn func(*INode) error) error {
	first, err := im.window(SectionINode, s)
	if err != nil {
		return err
	}
	st, err := im.open(s)
	if err != nil {
		return err
	}
	defer st.close()
	if first {
		if _, _, err := st.inodeHeader(); err != nil {
			return err
		}
	}
	_, err = inodes(ctx, st, fn)
	return err
}

// inodes decodes the remaining records of st as inodes and counts them.
func inodes(ctx context.Context, st *stream, fn func(*INode) error) (uint64, error) {
	var n INode
	var count uint64
	err := st.records(ctx, func(rec []byte, i uint64) error {
		if err := DecodeINode(rec, &n); err != nil {
			return &recordErr{section: st.name, index: i, err: err}
		}
		count++
		return fn(&n)
	})
	return count, err
}
