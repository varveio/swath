// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Package hdfs is an HDFS namespace as Swath's rows
// (swath/hdfs-entries/v1), which the importer of NameNode images
// (internal/importer/hdfsfsimage) writes too, and the live listing of a
// directory of one over WebHDFS (Open).
package hdfs

import (
	"encoding/binary"
	"regexp"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader"
)

// SourceKind is the dataset source's kind, an import's and a listing's.
const SourceKind = "hdfs"

const rootScheme = SourceKind + "://"

var nameservice = regexp.MustCompile(`^[0-9A-Za-z._:-]+$`)

// ValidNameservice reports whether ns can name a namespace in a dataset's
// source: a label, which Swath never resolves.
func ValidNameservice(ns string) bool { return nameservice.MatchString(ns) }

// Root is the source of the directory keyed prefix ("" or "a/b/").
func Root(ns, prefix string) string {
	if prefix == "" {
		return rootScheme + ns
	}
	return rootScheme + ns + "/" + prefix
}

// Kind is an inode type; its String form is the kind column value.
type Kind uint8

const (
	KindFile Kind = iota
	KindDir
	KindSymlink
)

var kindNames = [...]string{"file", "dir", "symlink"}

func (k Kind) String() string { return kindNames[k] }

// Presence bits mark which optional values an Entry holds (unset = null).
type Presence uint8

const (
	HasSize Presence = 1 << iota
	HasReplication
	HasBlocks
	HasAtime
	HasOwner
	HasGroup
	HasLink
)

// Entry is one inode's row payload.
type Entry struct {
	Owner      string
	Group      string
	LinkTarget string
	Size       int64 // logical bytes: a file's block lengths summed
	Mtime      int64 // UTC epoch microseconds
	Atime      int64
	Inode      int64 // the HDFS file id, as its bit pattern
	Blocks     int64
	Mode       uint32 // permission bits, sticky bit included
	Repl       uint32
	Kind       Kind
	Present    Presence
}

// Has reports whether every bit in p is present.
func (e *Entry) Has(p Presence) bool { return e.Present&p == p }

// Schema is swath/hdfs-entries/v1: one row per inode below the dataset's
// directory, directories included, each with a named kind. Names are
// bytes (key and link_target are unannotated BYTE_ARRAY). size is a file's
// logical length as the NameNode has it, 0 for a symlink and null
// for a directory; replication is null where HDFS has none (directories,
// symlinks, erasure-coded files); owner and group are the inode's user and
// group names, null where the source does not name them.
var Schema = schema.Bind(reader.HDFSEntriesV1, schema.Schema[Entry]{
	Info: schema.Info{Name: "swath_listing", Containers: schema.Match{Column: "kind", Value: KindDir.String()},
		Links: schema.Match{Column: "kind", Value: KindSymlink.String()}},
	Columns: []schema.Column[Entry]{
		{Int: func(e *Entry) (int64, bool) { return e.Size, e.Has(HasSize) }},
		{Int: func(e *Entry) (int64, bool) { return e.Mtime, true }},
		{Str: func(e *Entry) (string, bool) { return e.Kind.String(), true }, Values: kindNames[:]},
		{Int: func(e *Entry) (int64, bool) { return int64(e.Mode), true }},
		{Str: func(e *Entry) (string, bool) { return e.Owner, e.Has(HasOwner) }},
		{Str: func(e *Entry) (string, bool) { return e.Group, e.Has(HasGroup) }},
		{Int: func(e *Entry) (int64, bool) { return int64(e.Repl), e.Has(HasReplication) }},
		{Int: func(e *Entry) (int64, bool) { return e.Blocks, e.Has(HasBlocks) }},
		{Int: func(e *Entry) (int64, bool) { return e.Atime, e.Has(HasAtime) }},
		{Int: func(e *Entry) (int64, bool) { return e.Inode, true }},
		{Spec: schema.Spec{MaxBytes: MaxPathBytes}, Str: func(e *Entry) (string, bool) { return e.LinkTarget, e.Has(HasLink) }},
	},
	Bytes: entryBytes,
	Heap:  entryHeap,
	Codec: entryCodec{},
})

// MaxPathBytes is the UTF-8 length of the longest path HDFS creates:
// HdfsServerConstants.MAX_PATH_LENGTH, 8000 Java chars (UTF-16 code
// units), each at most 3 bytes in UTF-8. It bounds a name, whose own limit
// (dfs.namenode.fs-limits.max-component-length, 255 bytes by default) an
// operator can raise or turn off, and a symlink's target, whose length the
// NameNode does not check: a longer one fails the import or the listing.
const MaxPathBytes = 3 * 8000

// MaxKey is the longest key an import or a listing writes: a longer one
// fails it. The NameNode checks MaxPathBytes when a path is created but not
// when an ancestor is renamed, so a namespace can hold longer paths; the cap
// leaves headroom for them while it bounds the memory a key takes and the
// first and last keys a part's index records.
var MaxKey = Schema.MaxKeyBytes

func entryHeap(e *Entry) int64 { return int64(len(e.Owner) + len(e.Group) + len(e.LinkTarget)) }

// entryBytes is an entry's logical size: its strings and 8 or 4 bytes per
// present integer.
func entryBytes(e *Entry) int64 {
	n := entryHeap(e) + int64(len(e.Kind.String())) + 8*2 + 4 // mtime, inode, mode always
	for _, p := range [...]Presence{HasSize, HasBlocks, HasAtime} {
		if e.Has(p) {
			n += 8
		}
	}
	if e.Has(HasReplication) {
		n += 4
	}
	return n
}

// entryCodec is the spill encoding of an Entry: the presence bits, the
// kind, the present strings, then the integers as varints.
type entryCodec struct{}

func (entryCodec) Append(dst []byte, e *Entry) []byte {
	dst = append(dst, byte(e.Present), byte(e.Kind))
	if e.Has(HasOwner) {
		dst = schema.AppendString(dst, e.Owner)
	}
	if e.Has(HasGroup) {
		dst = schema.AppendString(dst, e.Group)
	}
	if e.Has(HasLink) {
		dst = schema.AppendString(dst, e.LinkTarget)
	}
	for _, v := range [...]int64{e.Size, e.Mtime, e.Atime, e.Inode, e.Blocks} {
		dst = binary.AppendVarint(dst, v)
	}
	return binary.AppendUvarint(binary.AppendUvarint(dst, uint64(e.Mode)), uint64(e.Repl))
}

// Decode fills all of e: an absent string is left empty.
func (entryCodec) Decode(d *schema.Decoder, e *Entry) {
	*e = Entry{Present: Presence(d.Byte()), Kind: Kind(d.Byte())}
	if e.Has(HasOwner) {
		e.Owner = d.Str()
	}
	if e.Has(HasGroup) {
		e.Group = d.Str()
	}
	if e.Has(HasLink) {
		e.LinkTarget = d.Str()
	}
	e.Size, e.Mtime, e.Atime, e.Inode, e.Blocks = d.Varint(), d.Varint(), d.Varint(), d.Varint(), d.Varint()
	e.Mode, e.Repl = uint32(d.Uvarint()), uint32(d.Uvarint())
}
