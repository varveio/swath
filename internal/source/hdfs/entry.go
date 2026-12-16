// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"fmt"
	"math"
	"strconv"
	"unique"

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs/webhdfs"
)

// entryOf is the row of st, listed in the directory keyed prefix: a
// directory's key ends in "/". It is the row the importer writes for the
// same inode (internal/importer/hdfsfsimage), but for blocks, which WebHDFS does
// not report: null. Mode is the permission bits and the sticky bit
// (Hadoop 2 set an ACL bit above them in WebHDFS's permission). Owner and
// group names repeat across a namespace, so each is held once (unique).
// A key longer than MaxKey is refused before it is built: else only a
// folder's bound (FolderBytes, after the key is built) would bound the
// keys of a deep tree.
func entryOf(prefix string, st *webhdfs.FileStatus) (schema.Row[Entry], error) {
	l := len(prefix) + len(st.PathSuffix)
	if st.Type == webhdfs.TypeDirectory {
		l++
	}
	if l > MaxKey {
		return schema.Row[Entry]{}, source.Unsupported(fmt.Errorf("hdfs: inode %d: a key of %d bytes, over the %d a key may be", st.FileID, l, MaxKey))
	}
	key := prefix + st.PathSuffix
	if st.Length < 0 || st.Replication < 0 ||
		min(st.ModificationTime, st.AccessTime) < math.MinInt64/1000 || max(st.ModificationTime, st.AccessTime) > math.MaxInt64/1000 {
		return schema.Row[Entry]{}, source.Violation(fmt.Errorf("hdfs: %+q has a negative length or replication, or a time outside the range of microseconds", key))
	}
	mode, err := strconv.ParseUint(st.Permission, 8, 16)
	if err != nil {
		return schema.Row[Entry]{}, source.Violation(fmt.Errorf("hdfs: %+q has permission %q", key, st.Permission))
	}
	e := Entry{Mtime: st.ModificationTime * 1000, Inode: st.FileID, Mode: uint32(mode) & 0o1777,
		Owner: unique.Make(st.Owner).Value(), Group: unique.Make(st.Group).Value(), Present: HasOwner | HasGroup}
	switch st.Type {
	case webhdfs.TypeDirectory:
		e.Kind = KindDir
		return schema.Row[Entry]{Key: key + "/", Data: e}, nil
	case webhdfs.TypeSymlink:
		e.Kind, e.LinkTarget = KindSymlink, st.Symlink
		e.Present |= HasSize | HasLink
	case webhdfs.TypeFile:
		e.Kind, e.Size = KindFile, st.Length
		e.Present |= HasSize
		if !st.ECBit {
			e.Repl = uint32(st.Replication)
			e.Present |= HasReplication
		}
	default:
		return schema.Row[Entry]{}, source.Violation(fmt.Errorf("hdfs: %+q has type %q", key, st.Type))
	}
	if st.AccessTime != 0 {
		e.Atime = st.AccessTime * 1000
		e.Present |= HasAtime
	}
	return schema.Row[Entry]{Key: key, Data: e}, nil
}
