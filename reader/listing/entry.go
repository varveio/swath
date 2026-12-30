// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package listing

import (
	"strconv"
	"time"
)

// Kind is what an entry is. Object stores have objects and common
// prefixes; local and tree sources have files, directories, symbolic links,
// hard links, other entries and entries of unknown kind. The zero Kind is no
// kind. The numeric values are not stable: record a kind by its String form.
type Kind uint8

const (
	// KindObject is an object in an object store.
	KindObject Kind = iota + 1
	// KindPrefix is a common prefix of an object store's delimiter listing:
	// a synthetic entry standing for the keys that begin with it. It is not
	// an object, says nothing about an object at exactly its key but in
	// its Entry's Self, and is never counted.
	KindPrefix
	// KindFile is a regular file.
	KindFile
	// KindDir is a directory. Its key ends in "/".
	KindDir
	// KindSymlink is a symbolic link. It is listed, never followed, and its
	// key has no trailing "/" whatever it points to.
	KindSymlink
	// KindHardlink is another name of a file that has its own row, as an
	// external listing records it. Its bytes belong to the entry
	// LinkTarget names, so its Size is 0; it is never dereferenced and is
	// not counted as a regular file.
	KindHardlink
	// KindOther is any other entry: a FIFO, a socket, a device or another
	// non-regular entry.
	KindOther
	// KindUnknown is a local entry whose kind the listing did not
	// resolve. Nothing is inferred from it: Summarize counts it only when
	// SummaryOptions.Kinds names KindUnknown, never as a file, and it
	// proves nothing absent at or under its key, which may be a directory
	// that was not read.
	KindUnknown
)

var kindNames = [...]string{
	KindObject:   "object",
	KindPrefix:   "prefix",
	KindFile:     "file",
	KindDir:      "dir",
	KindSymlink:  "symlink",
	KindHardlink: "hardlink",
	KindOther:    "other",
	KindUnknown:  "unknown",
}

// String returns the kind's name: object, prefix, file, dir, symlink,
// hardlink, other or unknown; Kind(N) for a value that is no kind.
func (k Kind) String() string {
	if int(k) < len(kindNames) && kindNames[k] != "" {
		return kindNames[k]
	}
	return "Kind(" + strconv.Itoa(int(k)) + ")"
}

// Entry is one listed entry. An optional value is a pointer: nil is
// unknown, never zero; Self, which is no value, says what its nil means.
// A file with several hard links is one Entry per directory entry;
// nothing is deduplicated.
type Entry struct {
	// Key is the entry's key. A KindDir's and a KindPrefix's end in "/".
	Key []byte
	// Kind is what the entry is.
	Kind Kind
	// Size is the logical size in bytes. A live source sets it on every
	// KindObject and KindFile; an inventory listed without sizes has none.
	// A KindPrefix has none.
	Size *int64
	// AllocatedBytes is the space a local entry takes on disk: st_blocks ×
	// 512.
	AllocatedBytes *int64
	// LastModified is an object's last-modified time or a local entry's
	// mtime.
	LastModified *time.Time
	// StorageClass is an object's storage class, or an Azure blob's access
	// tier.
	StorageClass *string
	// Device, Inode and Links are a local entry's st_dev, st_ino and
	// st_nlink. They are evidence of the entry as it was listed, not its
	// identity: device numbers can change across mounts and inode numbers
	// are reused.
	Device *uint64
	Inode  *uint64
	Links  *uint32
	// LinkTarget is a symbolic link's target as an inventory recorded it,
	// or the key a KindHardlink shares bytes with, its bytes unchanged:
	// nil when the inventory has none, and always on a live source, which
	// reads no link.
	LinkTarget []byte
	// Self, of a KindPrefix entry on an inventory's Page, is the object
	// whose key is exactly Key, such as a folder marker "a/": what the page
	// of that prefix returns as its Self. Nil there says that the inventory
	// lists no such object. On every other entry it is nil and says nothing;
	// a KindDir entry holds its directory's own values itself. Self.Key and
	// Key may share their bytes: change neither in place.
	Self *Entry
	// SubtreeEntries, of a KindPrefix or KindDir entry on an inventory's
	// Page, is how many entries the inventory lists under Key, at any depth
	// and of every kind, the one at Key itself included; common prefixes are
	// not entries. Nil is unknown, never zero: the page sets it only where
	// the reads that listed it established the count, and reads nothing more
	// for it, so a child spanning a part that no read has checked has none.
	SubtreeEntries *int64
}
