// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimagetest

import (
	"google.golang.org/protobuf/encoding/protowire"
)

// The Append functions encode one message (without its length prefix) in
// field order, as protobuf-java does, and append it to b.

func appendVarintField(b []byte, num protowire.Number, v uint64) []byte {
	b = protowire.AppendTag(b, num, protowire.VarintType)
	return protowire.AppendVarint(b, v)
}

func appendBytesField(b []byte, num protowire.Number, v []byte) []byte {
	b = protowire.AppendTag(b, num, protowire.BytesType)
	return protowire.AppendBytes(b, v)
}

func appendFixed64Field(b []byte, num protowire.Number, v uint64) []byte {
	b = protowire.AppendTag(b, num, protowire.Fixed64Type)
	return protowire.AppendFixed64(b, v)
}

// AppendDelimited appends msg with its varint length prefix.
func AppendDelimited(b, msg []byte) []byte {
	b = protowire.AppendVarint(b, uint64(len(msg)))
	return append(b, msg...)
}

// AppendNameSystem encodes a NameSystemSection.
func AppendNameSystem(b []byte, s *NameSystem) []byte {
	b = appendVarintField(b, 1, uint64(s.NamespaceID))
	b = appendVarintField(b, 2, s.GenstampV1)
	b = appendVarintField(b, 3, s.GenstampV2)
	b = appendVarintField(b, 4, s.GenstampV1Limit)
	b = appendVarintField(b, 5, s.LastAllocatedBlockID)
	b = appendVarintField(b, 6, s.TransactionID)
	if s.RollingUpgradeStartTime != 0 {
		b = appendVarintField(b, 7, s.RollingUpgradeStartTime)
	}
	return appendVarintField(b, 8, s.LastAllocatedStripedBlockID)
}

// AppendINodeSectionHeader encodes an INodeSection.
func AppendINodeSectionHeader(b []byte, lastInodeID, numInodes uint64) []byte {
	b = appendVarintField(b, 1, lastInodeID)
	return appendVarintField(b, 2, numInodes)
}

// AppendBlock encodes a BlockProto.
func AppendBlock(b []byte, k Block) []byte {
	b = appendVarintField(b, 1, k.ID)
	b = appendVarintField(b, 2, k.GenStamp)
	return appendVarintField(b, 3, k.NumBytes)
}

// AppendINode encodes an INode with the sub-message of its type, as
// Hadoop's FSImageFormatPBINode.Saver does.
func AppendINode(b []byte, n *INode) []byte {
	b = appendVarintField(b, 1, uint64(n.Type))
	b = appendVarintField(b, 2, n.ID)
	b = appendBytesField(b, 3, n.Name)
	var sub []byte
	var num protowire.Number
	switch n.Type {
	case File:
		num = 4
		if !n.Striped {
			sub = appendVarintField(sub, 1, uint64(n.Replication))
		}
		sub = appendVarintField(sub, 2, uint64(n.ModTime))
		sub = appendVarintField(sub, 3, uint64(n.AccessTime))
		sub = appendVarintField(sub, 4, n.PreferredBlockSize)
		sub = appendFixed64Field(sub, 5, n.Perm)
		var blk []byte
		for _, k := range n.Blocks {
			blk = AppendBlock(blk[:0], k)
			sub = appendBytesField(sub, 6, blk)
		}
		if n.UnderConstruction {
			var uc []byte
			uc = appendBytesField(uc, 1, []byte("DFSClient_test"))
			uc = appendBytesField(uc, 2, []byte("127.0.0.1"))
			sub = appendBytesField(sub, 7, uc)
		}
		if n.ACL {
			sub = appendBytesField(sub, 8, nil)
		}
		if n.XAttrs {
			sub = appendBytesField(sub, 9, nil)
		}
		sub = appendVarintField(sub, 10, uint64(n.StoragePolicyID))
		if n.Striped {
			sub = appendVarintField(sub, 11, 1)
			sub = appendVarintField(sub, 12, uint64(n.ECPolicyID))
		} else {
			sub = appendVarintField(sub, 11, 0)
		}
	case Directory:
		num = 5
		sub = appendVarintField(sub, 1, uint64(n.ModTime))
		sub = appendVarintField(sub, 2, uint64(n.NSQuota))
		sub = appendVarintField(sub, 3, uint64(n.DSQuota))
		sub = appendFixed64Field(sub, 4, n.Perm)
		if n.ACL {
			sub = appendBytesField(sub, 5, nil)
		}
		if n.XAttrs {
			sub = appendBytesField(sub, 6, nil)
		}
	case Symlink:
		num = 6
		sub = appendFixed64Field(sub, 1, n.Perm)
		sub = appendBytesField(sub, 2, n.Target)
		sub = appendVarintField(sub, 3, uint64(n.ModTime))
		sub = appendVarintField(sub, 4, uint64(n.AccessTime))
	default:
		return b
	}
	return appendBytesField(b, num, sub)
}

// AppendDirEntry encodes a DirEntry, packed unless e.Unpacked.
func AppendDirEntry(b []byte, e *DirEntry) []byte {
	b = appendVarintField(b, 1, e.Parent)
	if e.Unpacked {
		for _, c := range e.Children {
			b = appendVarintField(b, 2, c)
		}
		for _, c := range e.RefChildren {
			b = appendVarintField(b, 3, uint64(c))
		}
		return b
	}
	if len(e.Children) > 0 {
		n := 0
		for _, c := range e.Children {
			n += protowire.SizeVarint(c)
		}
		b = protowire.AppendTag(b, 2, protowire.BytesType)
		b = protowire.AppendVarint(b, uint64(n))
		for _, c := range e.Children {
			b = protowire.AppendVarint(b, c)
		}
	}
	if len(e.RefChildren) > 0 {
		n := 0
		for _, c := range e.RefChildren {
			n += protowire.SizeVarint(uint64(c))
		}
		b = protowire.AppendTag(b, 3, protowire.BytesType)
		b = protowire.AppendVarint(b, uint64(n))
		for _, c := range e.RefChildren {
			b = protowire.AppendVarint(b, uint64(c))
		}
	}
	return b
}

// AppendReference encodes an INodeReference as Hadoop's
// FSImageFormatPBSnapshot.Saver does: a WithName carries lastSnapshotId and
// its name, a DstReference its dstSnapshotId.
func AppendReference(b []byte, r *Reference) []byte {
	b = appendVarintField(b, 1, r.ReferredID)
	if r.Name != nil {
		b = appendBytesField(b, 2, r.Name)
	}
	if r.HasDst {
		return appendVarintField(b, 3, uint64(r.DstSnapshotID))
	}
	return appendVarintField(b, 4, uint64(r.LastSnapshotID))
}

// AppendStringEntry encodes a StringTableSection.Entry.
func AppendStringEntry(b []byte, s String) []byte {
	b = appendVarintField(b, 1, uint64(s.ID))
	return appendBytesField(b, 2, []byte(s.Str))
}

// AppendSummary encodes a FileSummary.
func AppendSummary(b []byte, s *Summary) []byte {
	b = appendVarintField(b, 1, uint64(s.OndiskVersion))
	b = appendVarintField(b, 2, uint64(uint32(s.LayoutVersion)))
	if s.Codec != "" {
		b = appendBytesField(b, 3, []byte(s.Codec))
	}
	var sec []byte
	for _, x := range s.Sections {
		sec = appendBytesField(sec[:0], 1, []byte(x.Name))
		sec = appendVarintField(sec, 2, x.Length)
		sec = appendVarintField(sec, 3, x.Offset)
		b = appendBytesField(b, 4, sec)
	}
	return b
}
