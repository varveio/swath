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
	"errors"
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

// knownSections maps each section name Hadoop writes to whether it is a
// sub-section: an entry of the parallel-load index (HDFS-14617) into its
// parent. This package reads every section whole, so a sub-section entry is
// only checked to lie inside the file.
var knownSections = map[string]bool{
	SectionNSInfo: false, SectionStringTable: false, SectionExtendedACL: false,
	SectionErasureCoding: false, SectionINode: false, SectionINodeReference: false,
	SectionSnapshot: false, SectionINodeDir: false, SectionFilesUC: false,
	SectionSnapshotDiff: false, SectionSecretManager: false, SectionCacheManager: false,
	SectionINodeSub: true, SectionINodeDirSub: true, SectionINodeReferenceSub: true, SectionSnapshotDiffSub: true,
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
	oldestLayoutVersion int32 = -63
	newestLayoutVersion int32 = -67
)

// fileVersion is FileSummary.ondiskVersion (FSImageUtil.FILE_VERSION).
const fileVersion = 1

// MaxPathBytes is the UTF-8 length of the longest path HDFS creates:
// HdfsServerConstants.MAX_PATH_LENGTH, 8000 Java chars (UTF-16 code
// units), each at most 3 bytes in UTF-8.
const MaxPathBytes = 3 * 8000

// limits bounds what an image may make the decoder read or allocate; tests
// shrink them (export_test.go).
type limits struct {
	// SummaryBytes bounds the delimited FileSummary.
	SummaryBytes int
	// Sections bounds the summary's section and sub-section entries.
	Sections int
	// RecordBytes bounds one delimited record (an inode, a directory entry,
	// a reference, a string-table entry, a section header). Hadoop keeps a
	// DirEntry under protobuf's 64 MiB message limit.
	RecordBytes int
	// StringTableBytes bounds the decoded bytes of STRING_TABLE, which
	// Strings holds in memory.
	StringTableBytes int64
	// StringBytes bounds one string of STRING_TABLE. Hadoop has no bound of
	// its own, but one string can name the owner of every inode, so each of
	// its bytes counts once an inode. No name need be longer than a path.
	StringBytes int
	// InflatedBytes and InflateRatio bound what a compressed section
	// inflates to: InflatedBytes, or InflateRatio times its stored bytes
	// where that is more. A record costs a reader that indexes it more
	// memory than its bytes, and deflate can store 1,032 of them in one.
	// Hadoop's own sections, which hold times, IDs and names, inflate
	// some ten times.
	InflatedBytes int64
	InflateRatio  int64
}

var defaultLimits = limits{
	SummaryBytes:     1 << 20,
	Sections:         1 << 16,
	RecordBytes:      64 << 20,
	StringTableBytes: 64 << 20,
	StringBytes:      MaxPathBytes,
	InflatedBytes:    64 << 20,
	InflateRatio:     100,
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
	// Sections lists the entries in FileSummary order (Hadoop writes them
	// in file order; nothing here relies on it).
	Sections []Section
}

// Image is an opened, validated fsimage.
type Image struct {
	r       io.ReaderAt
	limits  limits
	summary Summary
	// top holds each top-level section by name.
	top map[string]Section
}

// Open validates the container. r must not change while the Image is in
// use.
//
// It checks the magic, the trailing summary length, the delimited FileSummary
// (ondiskVersion 1, an accepted layout version and codec), and every section
// entry: a known name, inside the file between the magic and the summary, no
// two top-level sections overlapping and no name repeated.
func Open(r io.ReaderAt, size int64) (*Image, error) { return open(r, size, defaultLimits) }

func open(r io.ReaderAt, size int64, l limits) (*Image, error) {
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
	im := &Image{r: r, limits: l}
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
	case err == nil, errors.Is(err, io.EOF), errors.Is(err, io.ErrUnexpectedEOF):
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
	if s.LayoutVersion > oldestLayoutVersion || s.LayoutVersion < newestLayoutVersion {
		return unsupportedErr("layout version %d (accepted %d to %d, Hadoop 2.7 to 3.4)",
			s.LayoutVersion, oldestLayoutVersion, newestLayoutVersion)
	}
	if s.Codec != "" && s.Codec != CodecDefault && s.Codec != CodecGzip {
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
			// Far above any file, and small enough that Offset+Length
			// cannot overflow before checkSections bounds both.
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
	var top []Section
	for _, s := range im.summary.Sections {
		if s.Offset < int64(len(Magic)) || s.Length > sumStart-s.Offset {
			return formatErr("section %s [%d,+%d) lies outside the section area [%d,%d)",
				quoteName(s.Name), s.Offset, s.Length, len(Magic), sumStart)
		}
		sub, ok := knownSections[s.Name]
		switch {
		case !ok:
			return unsupportedErr("section %s", quoteName(s.Name))
		case sub:
			continue
		}
		if _, dup := im.top[s.Name]; dup {
			return formatErr("section %s appears twice", s.Name)
		}
		im.top[s.Name] = s
		// An empty section (Hadoop writes INODE_REFERENCE and
		// FILES_UNDERCONSTRUCTION empty when uncompressed) shares its
		// offset with the next one and overlaps nothing.
		if s.Length > 0 {
			top = append(top, s)
		}
	}
	for _, name := range []string{SectionNSInfo, SectionINode, SectionINodeDir} {
		if _, ok := im.top[name]; !ok {
			return formatErr("required section %s is missing", name)
		}
	}
	slices.SortFunc(top, func(a, b Section) int {
		return cmp.Or(cmp.Compare(a.Offset, b.Offset), cmp.Compare(a.Length, b.Length))
	})
	for i := 1; i < len(top); i++ {
		if top[i].Offset < top[i-1].end() {
			return formatErr("sections %s and %s overlap", top[i-1].Name, top[i].Name)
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
