// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/reader"
)

// inodeKind is an inode type; its String form is the kind column value.
type inodeKind uint8

const (
	kindFile inodeKind = iota
	kindDir
	kindSymlink
)

var kindNames = [...]string{"file", "dir", "symlink"}

func (k inodeKind) String() string { return kindNames[k] }

// presence bits mark which optional values an Entry holds (unset = null).
type presence uint8

const (
	hasSize presence = 1 << iota
	hasReplication
	hasBlocks
	hasAtime
	hasOwner
	hasGroup
	hasLink
)

// entry is one inode's row payload.
type entry struct {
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
	Kind       inodeKind
	Present    presence
}

// has reports whether every bit in p is present.
func (e *entry) has(p presence) bool { return e.Present&p == p }

// entrySchema is swath/hdfs-entries/v1: one row per inode below the dataset's
// directory, directories included, each with a named kind. Names are
// bytes (key and link_target are unannotated BYTE_ARRAY). size is a file's
// logical length as the checkpoint recorded it, 0 for a symlink and null
// for a directory; replication is null where HDFS has none (directories,
// symlinks, erasure-coded files); owner and group are the inode's user and
// group names, null where the source does not name them.
var entrySchema = schema.Bind(reader.HDFSEntriesV1, schema.Schema[entry]{
	Info: schema.Info{Name: "swath_listing", Containers: schema.Match{Column: "kind", Value: kindDir.String()},
		Links: schema.Match{Column: "kind", Value: kindSymlink.String()}},
	Columns: []schema.Column[entry]{
		{Int: func(e *entry) (int64, bool) { return e.Size, e.has(hasSize) }},
		{Int: func(e *entry) (int64, bool) { return e.Mtime, true }},
		{Str: func(e *entry) (string, bool) { return e.Kind.String(), true }, Values: kindNames[:]},
		{Int: func(e *entry) (int64, bool) { return int64(e.Mode), true }},
		{Str: func(e *entry) (string, bool) { return e.Owner, e.has(hasOwner) }},
		{Str: func(e *entry) (string, bool) { return e.Group, e.has(hasGroup) }},
		{Int: func(e *entry) (int64, bool) { return int64(e.Repl), e.has(hasReplication) }},
		{Int: func(e *entry) (int64, bool) { return e.Blocks, e.has(hasBlocks) }},
		{Int: func(e *entry) (int64, bool) { return e.Atime, e.has(hasAtime) }},
		{Int: func(e *entry) (int64, bool) { return e.Inode, true }},
		{Spec: schema.Spec{MaxBytes: maxPath}, Str: func(e *entry) (string, bool) { return e.LinkTarget, e.has(hasLink) }},
	},
	Bytes: entryBytes,
	Heap:  entryHeap,
})

// maxPath is the UTF-8 length of the longest path HDFS creates:
// HdfsServerConstants.MAX_PATH_LENGTH, 8000 Java chars (UTF-16 code
// units), each at most 3 bytes in UTF-8. It bounds a name, whose own limit
// (dfs.namenode.fs-limits.max-component-length, 255 bytes by default) an
// operator can raise or turn off, and a symlink's target, whose length the
// NameNode does not check: a longer one fails the import.
const maxPath = 3 * 8000

// maxKey is the longest key an import writes: a longer one fails it. The
// NameNode checks maxPath when a path is created but not when an ancestor
// is renamed, so a namespace can hold longer paths; the cap leaves headroom
// for them while it bounds the memory a key takes and the first and last
// keys a part's index records.
const maxKey = 64 << 10

func entryHeap(e *entry) int64 { return int64(len(e.Owner) + len(e.Group) + len(e.LinkTarget)) }

// entryBytes is an entry's logical size: its strings and 8 or 4 bytes per
// present integer.
func entryBytes(e *entry) int64 {
	n := entryHeap(e) + int64(len(e.Kind.String())) + 8*2 + 4 // mtime, inode, mode always
	for _, p := range [...]presence{hasSize, hasBlocks, hasAtime} {
		if e.has(p) {
			n += 8
		}
	}
	if e.has(hasReplication) {
		n += 4
	}
	return n
}
