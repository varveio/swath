// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package fsimage decodes Hadoop's protobuf NameNode checkpoint ("HDFSIMG1")
// without Hadoop: the container, NS_INFO, the inode, directory and reference
// sections, and the string table. It reads privileged, possibly hostile input:
// every offset, length, count and allocation is bounded, and no other section
// (SECRET_MANAGER in particular) is ever decoded.
//
// The format follows Hadoop 3.4.1 fsimage.proto, hdfs.proto (BlockProto),
// FSImageFormatProtobuf, FSImageFormatPBINode and FSImageUtil:
//
//	FILE    := "HDFSIMG1" SECTION* <FileSummary> length
//	length  := 4-byte big-endian size of the delimited FileSummary
//	SECTION := delimited protobuf records, one codec stream per section
//
// An Image is safe for concurrent use; its decoders share only the ReaderAt.
package fsimage

import (
	"cmp"
	"encoding/binary"
	"fmt"
	"io"
	"slices"

	"google.golang.org/protobuf/encoding/protowire"
)

// Magic opens every protobuf fsimage.
const Magic = "HDFSIMG1"

// RootID is the inode ID of the root directory (INodeId.ROOT_INODE_ID).
const RootID uint64 = 1<<14 + 1

// Section names (FSImageFormatProtobuf.SectionName).
const (
	SectionNSInfo            = "NS_INFO"
	SectionStringTable       = "STRING_TABLE"
	SectionExtendedACL       = "EXTENDED_ACL"
	SectionErasureCoding     = "ERASURE_CODING"
	SectionINode             = "INODE"
	SectionINodeSub          = "INODE_SUB"
	SectionINodeReference    = "INODE_REFERENCE"
	SectionINodeReferenceSub = "INODE_REFERENCE_SUB"
	SectionSnapshot          = "SNAPSHOT"
	SectionINodeDir          = "INODE_DIR"
	SectionINodeDirSub       = "INODE_DIR_SUB"
	SectionFilesUC           = "FILES_UNDERCONSTRUCTION"
	SectionSnapshotDiff      = "SNAPSHOT_DIFF"
	SectionSnapshotDiffSub   = "SNAPSHOT_DIFF_SUB"
	SectionSecretManager     = "SECRET_MANAGER"
	SectionCacheManager      = "CACHE_MANAGER"
)

// subParent maps each sub-section name to the section it divides.
var subParent = map[string]string{
	SectionINodeSub:          SectionINode,
	SectionINodeDirSub:       SectionINodeDir,
	SectionINodeReferenceSub: SectionINodeReference,
	SectionSnapshotDiffSub:   SectionSnapshotDiff,
}

var knownSections = map[string]bool{
	SectionNSInfo: true, SectionStringTable: true, SectionExtendedACL: true,
	SectionErasureCoding: true, SectionINode: true, SectionINodeReference: true,
	SectionSnapshot: true, SectionINodeDir: true, SectionFilesUC: true,
	SectionSnapshotDiff: true, SectionSecretManager: true, SectionCacheManager: true,
}

// Codec class names recorded in FileSummary.codec.
const (
	CodecDefault = "org.apache.hadoop.io.compress.DefaultCodec" // zlib streams
	CodecGzip    = "org.apache.hadoop.io.compress.GzipCodec"    // one gzip member per section
)

// Layout versions accepted: the protobuf layouts Hadoop 2.7 through 3.4 write
// (NameNodeLayoutVersion at each release). Hadoop writes its effective layout
// version, which during a rolling upgrade is the older release's.
//
//	-63 QUOTA_BY_STORAGE_TYPE       2.7.0 - 2.10.x
//	-64 ERASURE_CODING              3.0.x - 3.1.x
//	-65 EXPANDED_STRING_TABLE       3.2.x - 3.3.0
//	-66 SNAPSHOT_MODIFICATION_TIME  later 3.3.x
//	-67 NVDIMM_SUPPORT              3.4.x
//
// The sections and fields read here have the same encoding at every one of
// them; STRING_TABLE carries its own maskBits.
const (
	OldestLayoutVersion int32 = -63
	NewestLayoutVersion int32 = -67
)

// fileVersion is FileSummary.ondiskVersion (FSImageUtil.FILE_VERSION).
const fileVersion = 1

// Limits bounds what an image may make the decoder read or allocate.
type Limits struct {
	// SummaryBytes bounds the delimited FileSummary.
	SummaryBytes int
	// Sections bounds the summary's section and sub-section entries.
	Sections int
	// RecordBytes bounds one delimited record (an inode, a directory entry,
	// a reference, a string-table entry, a section header). Hadoop keeps a
	// DirEntry under protobuf's 64 MiB message limit.
	RecordBytes int
	// SectionBytes bounds the decoded (decompressed) bytes of one section.
	SectionBytes int64
	// StringTableBytes, if positive, bounds the decoded bytes of
	// STRING_TABLE in place of SectionBytes: Strings holds the table in
	// memory.
	StringTableBytes int64
}

// DefaultLimits is what Open applies.
var DefaultLimits = Limits{
	SummaryBytes:     1 << 20,
	Sections:         1 << 16,
	RecordBytes:      64 << 20,
	SectionBytes:     1 << 40,
	StringTableBytes: 64 << 20,
}

// Section is one FileSummary entry: a byte range of the file.
type Section struct {
	Name   string
	Offset int64
	Length int64
}

func (s Section) end() int64 { return s.Offset + s.Length }

// Summary is the decoded FileSummary.
type Summary struct {
	OndiskVersion uint32
	LayoutVersion int32
	// Codec is the recorded codec class name; empty for an uncompressed image.
	Codec string
	// Sections lists the entries in file order.
	Sections []Section
}

type codecKind uint8

const (
	codecNone codecKind = iota
	codecZlib
	codecGzip
)

// Image is an opened, validated fsimage.
type Image struct {
	r       io.ReaderAt
	size    int64
	limits  Limits
	summary Summary
	codec   codecKind
	// top holds each top-level section by name.
	top map[string]Section
	// subs holds each usable sub-section list by its parent's name: only
	// for an uncompressed image, where a window is independently decodable.
	subs map[string][]Section
}

// Open validates the container with DefaultLimits. r must not change while
// the Image is in use.
func Open(r io.ReaderAt, size int64) (*Image, error) {
	return OpenLimits(r, size, DefaultLimits)
}

// OpenLimits is Open with explicit limits. Every limit but StringTableBytes
// must be positive.
//
// It checks the magic, the trailing summary length, the delimited FileSummary
// (ondiskVersion 1, an accepted layout version and codec), and every section
// entry: a known name, inside the file between the magic and the summary, no
// two top-level sections overlapping, no name repeated, and each sub-section
// list contiguous, in order and covering its parent exactly.
func OpenLimits(r io.ReaderAt, size int64, l Limits) (*Image, error) {
	if l.SummaryBytes <= 0 || l.Sections <= 0 || l.RecordBytes <= 0 || l.SectionBytes <= 0 || l.StringTableBytes < 0 {
		return nil, fmt.Errorf("fsimage: limits must be positive (StringTableBytes zero or positive)")
	}
	const trailer = 4
	if size < int64(len(Magic))+trailer+1 {
		return nil, formatErr("file of %d bytes is too short", size)
	}
	var head [len(Magic)]byte
	if err := readAt(r, head[:], 0, "magic"); err != nil {
		return nil, err
	}
	if string(head[:]) != Magic {
		return nil, formatErr("missing %s magic", Magic)
	}
	var tail [trailer]byte
	if err := readAt(r, tail[:], size-trailer, "summary length"); err != nil {
		return nil, err
	}
	n := int64(int32(binary.BigEndian.Uint32(tail[:])))
	if n <= 0 || n > size-trailer-int64(len(Magic)) {
		return nil, formatErr("summary length %d does not fit a file of %d bytes", n, size)
	}
	if n > int64(l.SummaryBytes) {
		return nil, limitErr("summary of %d bytes exceeds %d", n, l.SummaryBytes)
	}
	sumStart := size - trailer - n
	buf := make([]byte, n)
	if err := readAt(r, buf, sumStart, "summary"); err != nil {
		return nil, err
	}
	msg, k := protowire.ConsumeBytes(buf)
	if k < 0 || k != len(buf) {
		return nil, formatErr("summary framing does not match its %d-byte length", n)
	}
	im := &Image{r: r, size: size, limits: l}
	if err := im.decodeSummary(msg); err != nil {
		return nil, err
	}
	if err := im.checkSections(sumStart); err != nil {
		return nil, err
	}
	return im, nil
}

// readAt fills p from off with the part of the file named what. A ReaderAt
// may report io.EOF with a full read at the end of its input; a short read
// is a truncated file.
func readAt(r io.ReaderAt, p []byte, off int64, what string) error {
	n, err := r.ReadAt(p, off)
	switch {
	case n == len(p):
		return nil
	case err == nil, err == io.EOF, err == io.ErrUnexpectedEOF:
		return formatErr("read %s: file shorter than its stated size", what)
	}
	return fmt.Errorf("fsimage: read %s: %w", what, err)
}

func (im *Image) decodeSummary(b []byte) error {
	const m = "FileSummary"
	s := &im.summary
	var haveDisk, haveLayout bool
	for len(b) > 0 {
		num, typ, n, err := consumeTag(m, b)
		if err != nil {
			return err
		}
		b = b[n:]
		switch num {
		case 1:
			s.OndiskVersion, n, err = consumeUint32(m, num, typ, b)
			haveDisk = true
		case 2:
			var v uint32
			v, n, err = consumeUint32(m, num, typ, b)
			s.LayoutVersion = int32(v)
			haveLayout = true
		case 3:
			var v []byte
			v, n, err = consumeBytes(m, num, typ, b)
			s.Codec = string(v)
		case 4:
			var v []byte
			if v, n, err = consumeBytes(m, num, typ, b); err == nil {
				if len(s.Sections) >= im.limits.Sections {
					return limitErr("more than %d sections", im.limits.Sections)
				}
				var sec Section
				if sec, err = decodeSection(v); err == nil {
					s.Sections = append(s.Sections, sec)
				}
			}
		default:
			n, err = skip(m, num, typ, b)
		}
		if err != nil {
			return err
		}
		b = b[n:]
	}
	if !haveDisk || !haveLayout {
		return formatErr("FileSummary lacks ondiskVersion or layoutVersion")
	}
	if s.OndiskVersion != fileVersion {
		return unsupportedErr("ondisk version %d (want %d)", s.OndiskVersion, fileVersion)
	}
	if s.LayoutVersion > OldestLayoutVersion || s.LayoutVersion < NewestLayoutVersion {
		return unsupportedErr("layout version %d (accepted %d to %d, Hadoop 2.7 to 3.4)",
			s.LayoutVersion, OldestLayoutVersion, NewestLayoutVersion)
	}
	switch s.Codec {
	case "":
		im.codec = codecNone
	case CodecDefault:
		im.codec = codecZlib
	case CodecGzip:
		im.codec = codecGzip
	default:
		return unsupportedErr("codec %s (accepted: none, %s, %s); re-save the image uncompressed with dfs.image.compress=false or convert it with hdfs oiv",
			quoteName(s.Codec), CodecDefault, CodecGzip)
	}
	return nil
}

func decodeSection(b []byte) (Section, error) {
	const m = "FileSummary.Section"
	var s Section
	var haveName bool
	for len(b) > 0 {
		num, typ, n, err := consumeTag(m, b)
		if err != nil {
			return s, err
		}
		b = b[n:]
		var v uint64
		switch num {
		case 1:
			var name []byte
			name, n, err = consumeBytes(m, num, typ, b)
			s.Name, haveName = string(name), true
		case 2, 3:
			v, n, err = consumeVarint(m, num, typ, b)
			if err == nil && v > 1<<62 {
				err = formatErr("%s field %d: value out of range", m, num)
			}
			if num == 2 {
				s.Length = int64(v)
			} else {
				s.Offset = int64(v)
			}
		default:
			n, err = skip(m, num, typ, b)
		}
		if err != nil {
			return s, err
		}
		b = b[n:]
	}
	if !haveName {
		return s, formatErr("%s lacks a name", m)
	}
	return s, nil
}

func (im *Image) checkSections(sumStart int64) error {
	im.top = make(map[string]Section)
	var subs []Section
	for _, s := range im.summary.Sections {
		if s.Offset < int64(len(Magic)) || s.Length > sumStart-s.Offset {
			return formatErr("section %s [%d,+%d) lies outside the section area [%d,%d)",
				quoteName(s.Name), s.Offset, s.Length, len(Magic), sumStart)
		}
		if _, ok := subParent[s.Name]; ok {
			subs = append(subs, s)
			continue
		}
		if !knownSections[s.Name] {
			return unsupportedErr("section %s", quoteName(s.Name))
		}
		if _, dup := im.top[s.Name]; dup {
			return formatErr("section %s appears twice", s.Name)
		}
		im.top[s.Name] = s
	}
	for _, name := range []string{SectionNSInfo, SectionINode, SectionINodeDir} {
		if _, ok := im.top[name]; !ok {
			return formatErr("required section %s is missing", name)
		}
	}
	// An empty section (Hadoop writes INODE_REFERENCE and
	// FILES_UNDERCONSTRUCTION empty when uncompressed) shares its offset
	// with the next one and overlaps nothing.
	top := make([]Section, 0, len(im.top))
	for _, s := range im.summary.Sections {
		if _, sub := subParent[s.Name]; !sub && s.Length > 0 {
			top = append(top, s)
		}
	}
	if err := checkDisjoint(top); err != nil {
		return err
	}
	// Hadoop commits sub-sections in order as it writes the parent, so
	// together they tile it: the first starts at the parent's offset (the
	// INODE header included) and the last ends at its end.
	byParent := make(map[string][]Section)
	for _, s := range subs {
		byParent[subParent[s.Name]] = append(byParent[subParent[s.Name]], s)
	}
	im.subs = make(map[string][]Section)
	for parent, list := range byParent {
		p, ok := im.top[parent]
		if !ok {
			return formatErr("%s sub-sections without a %s section", list[0].Name, parent)
		}
		slices.SortFunc(list, func(a, b Section) int { return cmp.Compare(a.Offset, b.Offset) })
		at := p.Offset
		for _, s := range list {
			if s.Offset != at || s.Length == 0 {
				return formatErr("%s sub-sections do not tile %s: [%d,+%d) where %d was expected",
					s.Name, parent, s.Offset, s.Length, at)
			}
			at = s.end()
		}
		if at != p.end() {
			return formatErr("%s sub-sections end at %d, not at the end of %s (%d)", list[0].Name, at, parent, p.end())
		}
		if im.codec == codecNone {
			im.subs[parent] = list
		}
	}
	return nil
}

func checkDisjoint(list []Section) error {
	slices.SortFunc(list, func(a, b Section) int {
		if c := cmp.Compare(a.Offset, b.Offset); c != 0 {
			return c
		}
		return cmp.Compare(a.Length, b.Length)
	})
	for i := 1; i < len(list); i++ {
		if list[i].Offset < list[i-1].end() {
			return formatErr("sections %s and %s overlap", list[i-1].Name, list[i].Name)
		}
	}
	return nil
}

// Summary returns the decoded FileSummary.
func (im *Image) Summary() Summary {
	s := im.summary
	s.Sections = slices.Clone(s.Sections)
	return s
}

// Section returns the top-level section named name.
func (im *Image) Section(name string) (Section, bool) {
	s, ok := im.top[name]
	return s, ok
}

// INodeSubsections returns the INODE_SUB windows (HDFS-14617) in file order,
// or nil if the image has none or is compressed. Hadoop writes them only for
// uncompressed images, since a compressed section is one codec stream and a
// window inside it cannot be inflated alone. The first window begins with the
// INodeSection header; INodesIn skips it.
func (im *Image) INodeSubsections() []Section {
	return slices.Clone(im.subs[SectionINode])
}

// DirSubsections returns the INODE_DIR_SUB windows in file order, or nil, on
// the same terms as INodeSubsections.
func (im *Image) DirSubsections() []Section {
	return slices.Clone(im.subs[SectionINodeDir])
}

// window resolves s to a section of parent this image can decode alone: the
// parent itself or one of its usable sub-sections. It reports whether the
// window begins with the parent's start (and so any header).
func (im *Image) window(parent string, s Section) (first bool, err error) {
	p, ok := im.top[parent]
	if !ok {
		return false, formatErr("no %s section", parent)
	}
	if s == p {
		return true, nil
	}
	for _, w := range im.subs[parent] {
		if s == w {
			return s.Offset == p.Offset, nil
		}
	}
	return false, fmt.Errorf("fsimage: [%d,+%d) is not a %s window of this image", s.Offset, s.Length, parent)
}
