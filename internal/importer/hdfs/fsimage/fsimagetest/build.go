// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimagetest

import (
	"bytes"
	"fmt"
	"io"
	"os"
	"strconv"
)

// Image describes a small image.
type Image struct {
	Options
	// LastINodeID defaults to the largest inode ID; NumINodes to the
	// number of inodes.
	LastINodeID uint64
	NumINodes   uint64
	INodes      []INode
	Dirs        []DirEntry
	Refs        []Reference
}

// Write streams the image to w.
func (img *Image) Write(w io.Writer) (Summary, error) {
	wr, err := NewWriter(w, img.Options)
	if err != nil {
		return Summary{}, err
	}
	last, num := img.LastINodeID, img.NumINodes
	if last == 0 {
		for i := range img.INodes {
			last = max(last, img.INodes[i].ID)
		}
	}
	if num == 0 {
		num = uint64(len(img.INodes))
	}
	if err := wr.INodeHeader(last, num); err != nil {
		return Summary{}, err
	}
	for i := range img.INodes {
		if err := wr.INode(&img.INodes[i]); err != nil {
			return Summary{}, err
		}
	}
	for i := range img.Dirs {
		if err := wr.Dir(&img.Dirs[i]); err != nil {
			return Summary{}, err
		}
	}
	for i := range img.Refs {
		if err := wr.Ref(&img.Refs[i]); err != nil {
			return Summary{}, err
		}
	}
	return wr.Close()
}

// Build returns the image's bytes and summary.
func (img *Image) Build() ([]byte, Summary, error) {
	var b bytes.Buffer
	s, err := img.Write(&b)
	return b.Bytes(), s, err
}

// MustBuild is Build for test setup; it panics on error.
func (img *Image) MustBuild() ([]byte, Summary) {
	b, s, err := img.Build()
	if err != nil {
		panic(err)
	}
	return b, s
}

// Find returns the summary entry named name, or panics.
func (s Summary) Find(name string) Section {
	for _, x := range s.Sections {
		if x.Name == name {
			return x
		}
	}
	panic("fsimagetest: no section " + strconv.Quote(name))
}

// Sample is a small namespace with every inode type, multi-block,
// under-construction, striped and quota'd inodes, awkward names, a rename
// reference of each kind and a Hadoop 3.x string table:
//
//	/                      root, quota
//	/a/                    dir, 2 children and 1 reference child
//	/a/f1                  3 blocks: 134217728 + 134217728 + 1290 bytes
//	/a/link -> ../a/f1     symlink
//	/a/<ref 0>             DstReference to inode 16392
//	/b\xff%41\x01/          dir: invalid UTF-8, a literal percent, a control byte; quota
//	/b/uc                  under construction, 1 block of 7 bytes
//	/b/ec                  striped, policy 2, 1 block group of 393216 bytes
//	/e/                    empty dir (no DirEntry)
//	16392 "renamed"        reached only through the reference
//	16393 "deleted"        a file in no DirEntry (snapshot-retained)
func Sample(o Options) *Image {
	const t0 = 1700000000000
	p := func(mode uint16) uint64 { return Perm(1, 1, mode) }
	if o.NameSystem == (NameSystem{}) {
		o.NameSystem = NameSystem{NamespaceID: 123456789, GenstampV1: 1000, GenstampV2: 1042,
			LastAllocatedBlockID: 1073741900, TransactionID: 4242}
	}
	if o.Strings == nil {
		o.StringMaskBits = MaskBits
		o.Strings = []String{{Key(UserOrdinal, 1), "hdfs"}, {Key(GroupOrdinal, 1), "supergroup"}}
	}
	return &Image{
		Options: o,
		INodes: []INode{
			{ID: RootID, Type: Directory, ModTime: t0, Perm: p(0o755), NSQuota: 1<<63 - 1, DSQuota: -1},
			{ID: 16386, Type: Directory, Name: []byte("a"), ModTime: t0 + 1, Perm: p(0o755), NSQuota: -1, DSQuota: -1},
			{ID: 16387, Type: File, Name: []byte("f1"), ModTime: t0 + 2, AccessTime: t0 + 3, Perm: p(0o644),
				Replication: 3, PreferredBlockSize: 134217728,
				Blocks: []Block{{1073741825, 1001, 134217728}, {1073741826, 1002, 134217728}, {1073741827, 1003, 1290}}},
			{ID: 16388, Type: Symlink, Name: []byte("link"), Target: []byte("../a/f1"), ModTime: t0 + 4, AccessTime: t0 + 5, Perm: p(0o777)},
			{ID: 16389, Type: Directory, Name: []byte("b\xff%41\x01"), ModTime: t0 + 6, Perm: p(0o1777), NSQuota: 100, DSQuota: 1 << 30},
			{ID: 16390, Type: File, Name: []byte("uc"), ModTime: t0 + 7, AccessTime: t0 + 7, Perm: p(0o600),
				Replication: 1, PreferredBlockSize: 1 << 20, UnderConstruction: true, Blocks: []Block{{1073741828, 1004, 7}}},
			{ID: 16391, Type: File, Name: []byte("ec"), ModTime: t0 + 8, AccessTime: t0 + 8, Perm: p(0o640),
				PreferredBlockSize: 1 << 20, Striped: true, ECPolicyID: 2,
				Blocks: []Block{{-9223372036854775792 & (1<<64 - 1), 1005, 393216}}},
			{ID: 16392, Type: File, Name: []byte("renamed"), ModTime: t0 + 9, AccessTime: t0 + 9, Perm: p(0o644), Replication: 2, PreferredBlockSize: 1 << 20},
			{ID: 16393, Type: File, Name: []byte("deleted"), ModTime: t0 + 10, AccessTime: t0 + 10, Perm: p(0o644), Replication: 2, PreferredBlockSize: 1 << 20},
			{ID: 16394, Type: Directory, Name: []byte("e"), ModTime: t0 + 11, Perm: p(0o700), NSQuota: -1, DSQuota: -1},
		},
		Dirs: []DirEntry{
			{Parent: RootID, Children: []uint64{16386, 16389, 16394}},
			{Parent: 16386, Children: []uint64{16387, 16388}, RefChildren: []uint32{0}},
			{Parent: 16389, Children: []uint64{16391, 16390}},
		},
		Refs: []Reference{
			{ReferredID: 16392, HasDst: true, DstSnapshotID: 1},
			{ReferredID: 16392, Name: []byte("old"), LastSnapshotID: 1},
		},
	}
}

// WriteFile writes the image to path.
func (img *Image) WriteFile(path string) (Summary, error) {
	f, err := os.Create(path)
	if err != nil {
		return Summary{}, err
	}
	s, err := img.Write(f)
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		return Summary{}, fmt.Errorf("fsimagetest: write %s: %w", path, err)
	}
	return s, nil
}
