// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package fsimagetest writes Hadoop protobuf fsimages for tests: small images
// from a description, large synthetic namespaces streamed to a file, and the
// low-level encoders and hooks tests need to build malformed ones. It is an
// encoder written from fsimage.proto independently of package fsimage, and
// its images load in Hadoop's offline image viewer.
package fsimagetest

import (
	"bufio"
	"compress/gzip"
	"compress/zlib"
	"encoding/binary"
	"errors"
	"fmt"
	"io"

	"google.golang.org/protobuf/encoding/protowire"
)

// Codec selects the section compression.
type Codec uint8

// The codecs Hadoop's DefaultCodec and GzipCodec write.
const (
	None Codec = iota
	Zlib
	Gzip
)

// Codec class names as Hadoop records them in FileSummary.codec.
const (
	DefaultCodecClass = "org.apache.hadoop.io.compress.DefaultCodec"
	GzipCodecClass    = "org.apache.hadoop.io.compress.GzipCodec"
)

// LayoutVersion is the default layout version, Hadoop 3.4's.
const LayoutVersion int32 = -67

// RootID is the root directory's inode ID.
const RootID uint64 = 16385

// The SerialNumberManager ordinals and the maskBits Hadoop 3.x writes.
const (
	UserOrdinal  = 1
	GroupOrdinal = 2
	MaskBits     = 3
)

// Key is the STRING_TABLE id Hadoop 3.x stores for serial id of the table
// with the given ordinal: id | ordinal<<29.
func Key(ordinal, id uint32) uint32 { return id | ordinal<<(32-MaskBits) }

// Perm packs a permission long: user id in bits 40-63, group id in bits
// 16-39, mode in bits 0-15.
func Perm(user, group uint32, mode uint16) uint64 {
	return uint64(user)<<40 | uint64(group&(1<<24-1))<<16 | uint64(mode)
}

// Type is an inode type.
type Type uint8

// The inode types.
const (
	File      Type = 1
	Directory Type = 2
	Symlink   Type = 3
)

// Block is one BlockProto.
type Block struct {
	ID       uint64
	GenStamp uint64
	NumBytes uint64
}

// INode describes one INodeSection.INode. Fields of other types are ignored.
type INode struct {
	ID         uint64
	Type       Type
	Name       []byte
	Perm       uint64
	ModTime    int64
	AccessTime int64
	// File.
	Replication        uint32
	PreferredBlockSize uint64
	Blocks             []Block
	UnderConstruction  bool
	// Striped writes blockType STRIPED and erasureCodingPolicyID instead
	// of replication, as Hadoop does for an erasure-coded file.
	Striped         bool
	ECPolicyID      uint32
	StoragePolicyID uint32
	ACL, XAttrs     bool
	// Directory. Hadoop writes -1 for no quota.
	NSQuota, DSQuota int64
	// Symlink.
	Target []byte
	// Raw, if not nil, is written as the record's message bytes instead.
	Raw []byte
}

// DirEntry describes one INodeDirectorySection.DirEntry.
type DirEntry struct {
	Parent      uint64
	Children    []uint64
	RefChildren []uint32
	// Unpacked writes each repeated value as its own field, which protobuf
	// readers must accept although Hadoop writes packed runs.
	Unpacked bool
	Raw      []byte
}

// Reference describes one INodeReferenceSection.INodeReference.
type Reference struct {
	ReferredID uint64
	Name       []byte
	// HasDst writes dstSnapshotId (a DstReference); otherwise the entry is
	// a WithName with lastSnapshotId.
	HasDst         bool
	DstSnapshotID  uint32
	LastSnapshotID uint32
	Raw            []byte
}

// String is one STRING_TABLE entry.
type String struct {
	ID  uint32
	Str string
}

// NameSystem is the NS_INFO content.
type NameSystem struct {
	NamespaceID                 uint32
	GenstampV1, GenstampV2      uint64
	GenstampV1Limit             uint64
	LastAllocatedBlockID        uint64
	TransactionID               uint64
	RollingUpgradeStartTime     uint64 // written when nonzero
	LastAllocatedStripedBlockID uint64
}

// Section is one FileSummary entry.
type Section struct {
	Name   string
	Offset uint64
	Length uint64
}

// Summary is the FileSummary as written.
type Summary struct {
	OndiskVersion uint32
	LayoutVersion int32
	Codec         string
	Sections      []Section
}

// RawSection is a section stored verbatim (after compression, if any).
type RawSection struct {
	Name string
	Data []byte
}

// Options configures a Writer.
type Options struct {
	// LayoutVersion defaults to LayoutVersion.
	LayoutVersion int32
	Codec         Codec
	// SubSection, if positive, writes INODE_SUB and INODE_DIR_SUB entries as
	// Hadoop's parallel save does with this many inodes per sub-section
	// (dfs.image.parallel.inode.threshold reached): a sub-section closes
	// after every SubSection inodes, and after the directory entry that
	// brings the children written since the last one to SubSection.
	// Hadoop writes them only uncompressed.
	SubSection int
	NameSystem NameSystem
	// StringMaskBits and Strings are the STRING_TABLE header and entries,
	// stored as given (see Key).
	StringMaskBits uint32
	Strings        []String
	// Secret is SECRET_MANAGER's stored payload; nil writes an empty
	// SecretManagerSection.
	Secret []byte
	// Extra sections are stored after CACHE_MANAGER, before STRING_TABLE.
	Extra []RawSection
	// EditSummary, if set, may change the summary before it is written.
	EditSummary func(*Summary)
}

type phase uint8

const (
	phaseStart phase = iota
	phaseINodes
	phaseDirs
	phaseRefs
	phaseDone
)

// Writer streams an image. Call INodeHeader, then INode for each inode, then
// Dir for each directory entry, then Ref for each reference, then Close; a
// method moves the writer forward through the sections and never back.
type Writer struct {
	o       Options
	cw      *countWriter
	bw      *bufio.Writer
	out     io.Writer // the current section's stream
	zc      io.WriteCloser
	start   uint64
	subAt   uint64
	sum     Summary
	ph      phase
	inodes  int
	subKids int
	buf     []byte
	rec     []byte
	err     error
}

type countWriter struct {
	w io.Writer
	n uint64
}

func (c *countWriter) Write(p []byte) (int, error) {
	n, err := c.w.Write(p)
	c.n += uint64(n)
	return n, err
}

// NewWriter writes the magic, NS_INFO and, from layout -64 on, an empty
// ERASURE_CODING section.
func NewWriter(w io.Writer, o Options) (*Writer, error) {
	if o.LayoutVersion == 0 {
		o.LayoutVersion = LayoutVersion
	}
	if o.SubSection > 0 && o.Codec != None {
		return nil, errors.New("fsimagetest: Hadoop writes sub-sections only uncompressed")
	}
	bw := bufio.NewWriterSize(w, 1<<20)
	wr := &Writer{o: o, bw: bw, cw: &countWriter{w: bw}}
	wr.sum = Summary{OndiskVersion: 1, LayoutVersion: o.LayoutVersion}
	switch o.Codec {
	case Zlib:
		wr.sum.Codec = DefaultCodecClass
	case Gzip:
		wr.sum.Codec = GzipCodecClass
	}
	if _, err := wr.cw.Write([]byte("HDFSIMG1")); err != nil {
		return nil, err
	}
	wr.start, wr.subAt = wr.cw.n, wr.cw.n
	wr.begin()
	wr.delimited(AppendNameSystem(nil, &o.NameSystem))
	wr.commit("NS_INFO")
	if o.LayoutVersion <= -64 {
		wr.delimited(nil) // ErasureCodingSection with no policies
		wr.commit("ERASURE_CODING")
	}
	return wr, wr.err
}

func (w *Writer) begin() {
	if w.err != nil {
		return
	}
	switch w.o.Codec {
	case Zlib:
		w.zc = zlib.NewWriter(w.cw)
	case Gzip:
		w.zc = gzip.NewWriter(w.cw)
	default:
		w.zc = nil
		w.out = w.cw
		return
	}
	w.out = w.zc
}

func (w *Writer) write(p []byte) {
	if w.err == nil {
		_, w.err = w.out.Write(p)
	}
}

func (w *Writer) delimited(msg []byte) {
	w.buf = protowire.AppendVarint(w.buf[:0], uint64(len(msg)))
	w.write(w.buf)
	w.write(msg)
}

// commit closes the current section and starts the next one's stream.
func (w *Writer) commit(name string) {
	if w.err != nil {
		return
	}
	if w.zc != nil {
		if w.err = w.zc.Close(); w.err != nil {
			return
		}
	}
	w.sum.Sections = append(w.sum.Sections, Section{Name: name, Offset: w.start, Length: w.cw.n - w.start})
	w.start, w.subAt = w.cw.n, w.cw.n
	w.begin()
}

func (w *Writer) commitSub(name string) {
	if w.err != nil || w.o.SubSection <= 0 || w.cw.n == w.subAt {
		return
	}
	w.sum.Sections = append(w.sum.Sections, Section{Name: name, Offset: w.subAt, Length: w.cw.n - w.subAt})
	w.subAt = w.cw.n
}

func (w *Writer) advance(to phase) error {
	if w.err != nil {
		return w.err
	}
	if to < w.ph {
		return fmt.Errorf("fsimagetest: sections must be written in order")
	}
	for w.ph < to {
		switch w.ph {
		case phaseStart:
			w.delimited(AppendINodeSectionHeader(nil, 0, 0))
		case phaseINodes:
			w.commitSub("INODE_SUB")
			w.commit("INODE")
		case phaseDirs:
			w.commitSub("INODE_DIR_SUB")
			w.commit("INODE_DIR")
			w.commit("FILES_UNDERCONSTRUCTION")
			w.delimited(nil) // SnapshotSection: no snapshots
			w.commit("SNAPSHOT")
		case phaseRefs:
			w.commit("INODE_REFERENCE")
			if w.o.Secret != nil {
				w.write(w.o.Secret)
			} else {
				w.delimited(nil)
			}
			w.commit("SECRET_MANAGER")
			var cm []byte
			cm = protowire.AppendTag(cm, 1, protowire.VarintType)
			cm = protowire.AppendVarint(cm, 1)
			cm = protowire.AppendTag(cm, 2, protowire.VarintType)
			cm = protowire.AppendVarint(cm, 0)
			cm = protowire.AppendTag(cm, 3, protowire.VarintType)
			cm = protowire.AppendVarint(cm, 0)
			w.delimited(cm)
			w.commit("CACHE_MANAGER")
		}
		w.ph++
	}
	return w.err
}

// INodeHeader writes the INodeSection header. Writing an inode without it
// writes a zero header.
func (w *Writer) INodeHeader(lastInodeID, numInodes uint64) error {
	if w.ph != phaseStart {
		return fmt.Errorf("fsimagetest: INodeHeader after the INODE section began")
	}
	w.delimited(AppendINodeSectionHeader(nil, lastInodeID, numInodes))
	w.ph = phaseINodes
	return w.err
}

// INode writes one inode record.
func (w *Writer) INode(n *INode) error {
	if err := w.advance(phaseINodes); err != nil {
		return err
	}
	if n.Raw != nil {
		w.delimited(n.Raw)
	} else {
		w.rec = AppendINode(w.rec[:0], n)
		w.delimited(w.rec)
	}
	w.inodes++
	if w.o.SubSection > 0 && w.inodes%w.o.SubSection == 0 {
		w.commitSub("INODE_SUB")
	}
	return w.err
}

// Dir writes one directory entry.
func (w *Writer) Dir(e *DirEntry) error {
	if err := w.advance(phaseDirs); err != nil {
		return err
	}
	if e.Raw != nil {
		w.delimited(e.Raw)
	} else {
		w.rec = AppendDirEntry(w.rec[:0], e)
		w.delimited(w.rec)
	}
	w.subKids += len(e.Children) + len(e.RefChildren)
	if w.o.SubSection > 0 && w.subKids >= w.o.SubSection {
		w.subKids = 0
		w.commitSub("INODE_DIR_SUB")
	}
	return w.err
}

// Ref writes one reference.
func (w *Writer) Ref(r *Reference) error {
	if err := w.advance(phaseRefs); err != nil {
		return err
	}
	if r.Raw != nil {
		w.delimited(r.Raw)
	} else {
		w.rec = AppendReference(w.rec[:0], r)
		w.delimited(w.rec)
	}
	return w.err
}

// Close writes the remaining sections, STRING_TABLE, the summary and its
// length, flushes, and returns the summary as written.
func (w *Writer) Close() (Summary, error) {
	if err := w.advance(phaseDone); err != nil {
		return Summary{}, err
	}
	for _, x := range w.o.Extra {
		w.write(x.Data)
		w.commit(x.Name)
	}
	var h []byte
	h = protowire.AppendTag(h, 1, protowire.VarintType)
	h = protowire.AppendVarint(h, uint64(len(w.o.Strings)))
	h = protowire.AppendTag(h, 2, protowire.VarintType)
	h = protowire.AppendVarint(h, uint64(w.o.StringMaskBits))
	w.delimited(h)
	for _, s := range w.o.Strings {
		w.delimited(AppendStringEntry(nil, s))
	}
	w.commit("STRING_TABLE")
	w.zc = nil // the stream begun after the last commit holds nothing
	if w.err != nil {
		return Summary{}, w.err
	}
	if w.o.EditSummary != nil {
		w.o.EditSummary(&w.sum)
	}
	msg := AppendSummary(nil, &w.sum)
	tail := protowire.AppendVarint(nil, uint64(len(msg)))
	tail = append(tail, msg...)
	tail = binary.BigEndian.AppendUint32(tail, uint32(len(tail)))
	if _, err := w.cw.Write(tail); err != nil {
		return Summary{}, err
	}
	if err := w.bw.Flush(); err != nil {
		return Summary{}, err
	}
	return w.sum, nil
}

func (c Codec) String() string {
	switch c {
	case None:
		return "none"
	case Zlib:
		return "zlib"
	case Gzip:
		return "gzip"
	}
	return "invalid"
}
