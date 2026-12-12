// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"encoding/binary"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader"
)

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

// Schema is swath/hdfs-entries/v1: one row per inode below the listed
// directory, directories included, each with a named kind. Names are
// bytes (key and link_target are unannotated BYTE_ARRAY). size is a file's
// logical length as the checkpoint recorded it, 0 for a symlink and null
// for a directory; replication is null where HDFS has none (directories,
// symlinks, erasure-coded files); owner and group are the names the image's
// string table holds, null where it holds none.
var Schema = schema.Bind(reader.HDFSEntriesV1, schema.Schema[Entry]{
	Info: schema.Info{Name: "swath_listing", Containers: schema.Match{Column: "kind", Value: KindDir.String()},
		Links: schema.Match{Column: "kind", Value: KindSymlink.String()}},
	Columns: []schema.Column[Entry]{
		intCol(HasSize, func(e *Entry) int64 { return e.Size }),
		{Int: func(e *Entry) (int64, bool) { return e.Mtime, true }},
		{Str: func(e *Entry) (string, bool) { return e.Kind.String(), true }, Values: kindNames[:]},
		{Int: func(e *Entry) (int64, bool) { return int64(e.Mode), true }},
		{Str: func(e *Entry) (string, bool) { return e.Owner, e.Has(HasOwner) }},
		{Str: func(e *Entry) (string, bool) { return e.Group, e.Has(HasGroup) }},
		intCol(HasReplication, func(e *Entry) int64 { return int64(e.Repl) }),
		intCol(HasBlocks, func(e *Entry) int64 { return e.Blocks }),
		intCol(HasAtime, func(e *Entry) int64 { return e.Atime }),
		{Int: func(e *Entry) (int64, bool) { return e.Inode, true }},
		{Spec: schema.Spec{MaxBytes: maxPath}, Str: func(e *Entry) (string, bool) { return e.LinkTarget, e.Has(HasLink) }},
	},
	Bytes: entryBytes,
	Heap:  entryHeap,
	Codec: entryCodec{},
})

// maxPath is the longest path HDFS accepts (HdfsServerConstants
// MAX_PATH_LENGTH): a longer symlink target fails the run.
const maxPath = 8000

func intCol(p Presence, get func(*Entry) int64) schema.Column[Entry] {
	return schema.Column[Entry]{Int: func(e *Entry) (int64, bool) { return get(e), e.Has(p) }}
}

func entryHeap(e *Entry) int64 { return int64(len(e.Owner) + len(e.Group) + len(e.LinkTarget)) }

// entryBytes is an entry's logical size: its strings and 8 or 4 bytes per
// present integer.
func entryBytes(e *Entry) int64 {
	n := entryHeap(e) + int64(len(e.Kind.String())) + 8*3 + 4 // mtime, inode, mode always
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
	for i, s := range [...]string{e.Owner, e.Group, e.LinkTarget} {
		if e.Has(stringFields[i]) {
			dst = schema.AppendString(dst, s)
		}
	}
	for _, v := range [...]int64{e.Size, e.Mtime, e.Atime, e.Inode, e.Blocks} {
		dst = binary.AppendVarint(dst, v)
	}
	return binary.AppendUvarint(binary.AppendUvarint(dst, uint64(e.Mode)), uint64(e.Repl))
}

var stringFields = [...]Presence{HasOwner, HasGroup, HasLink}

func (entryCodec) Decode(d *schema.Decoder, e *Entry) {
	e.Present, e.Kind = Presence(d.Byte()), Kind(d.Byte())
	for i, s := range [...]*string{&e.Owner, &e.Group, &e.LinkTarget} {
		if e.Has(stringFields[i]) {
			*s = d.Str()
		}
	}
	for _, v := range [...]*int64{&e.Size, &e.Mtime, &e.Atime, &e.Inode, &e.Blocks} {
		*v = d.Varint()
	}
	e.Mode, e.Repl = uint32(d.Uvarint()), uint32(d.Uvarint())
}
