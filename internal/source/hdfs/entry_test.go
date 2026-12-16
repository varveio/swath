// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"errors"
	"math"
	"testing"

	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs/webhdfs"
)

// TestEntryOf: a status's row is the importer's row of the same inode,
// blocks null.
func TestEntryOf(t *testing.T) {
	base := webhdfs.FileStatus{PathSuffix: "n", ModificationTime: 1700000000123, AccessTime: 1700000059987, Permission: "644",
		Owner: "alice", Group: "eng", Replication: 3, FileID: 16390}
	with := func(f func(*webhdfs.FileStatus)) webhdfs.FileStatus { st := base; f(&st); return st }
	own := HasOwner | HasGroup
	for _, c := range []struct {
		name string
		st   webhdfs.FileStatus
		key  string
		dir  bool
		want Entry
	}{
		{"file", with(func(s *webhdfs.FileStatus) { s.Type, s.Length = webhdfs.TypeFile, 10 }), "p/n", false,
			Entry{Kind: KindFile, Size: 10, Mtime: 1700000000123000, Atime: 1700000059987000, Mode: 0o644, Owner: "alice", Group: "eng", Repl: 3, Inode: 16390,
				Present: own | HasSize | HasReplication | HasAtime}},
		{"never accessed", with(func(s *webhdfs.FileStatus) { s.Type, s.AccessTime = webhdfs.TypeFile, 0 }), "p/n", false,
			Entry{Kind: KindFile, Mtime: 1700000000123000, Mode: 0o644, Owner: "alice", Group: "eng", Repl: 3, Inode: 16390, Present: own | HasSize | HasReplication}},
		{"erasure-coded", with(func(s *webhdfs.FileStatus) { s.Type, s.Length, s.ECBit = webhdfs.TypeFile, 5, true }), "p/n", false,
			Entry{Kind: KindFile, Size: 5, Mtime: 1700000000123000, Atime: 1700000059987000, Mode: 0o644, Owner: "alice", Group: "eng", Inode: 16390,
				Present: own | HasSize | HasAtime}},
		{"directory", with(func(s *webhdfs.FileStatus) {
			s.Type, s.Permission, s.Replication, s.AccessTime = webhdfs.TypeDirectory, "1777", 0, 0
		}), "p/n/", true,
			Entry{Kind: KindDir, Mtime: 1700000000123000, Mode: 0o1777, Owner: "alice", Group: "eng", Inode: 16390, Present: own}},
		{"symlink", with(func(s *webhdfs.FileStatus) {
			s.Type, s.Symlink, s.Replication, s.Length, s.Permission = webhdfs.TypeSymlink, "/t", 0, 2, "777"
		}), "p/n", false,
			Entry{Kind: KindSymlink, LinkTarget: "/t", Mtime: 1700000000123000, Atime: 1700000059987000, Mode: 0o777, Owner: "alice", Group: "eng", Inode: 16390,
				Present: own | HasSize | HasLink | HasAtime}},
		{"Hadoop 2's ACL bit", with(func(s *webhdfs.FileStatus) { s.Type, s.Permission = webhdfs.TypeFile, "10750" }), "p/n", false,
			Entry{Kind: KindFile, Mtime: 1700000000123000, Atime: 1700000059987000, Mode: 0o750, Owner: "alice", Group: "eng", Repl: 3, Inode: 16390,
				Present: own | HasSize | HasReplication | HasAtime}},
	} {
		row, err := entryOf("p/", &c.st)
		dir := row.Data.Kind == KindDir
		if err != nil || row.Key != c.key || dir != c.dir || row.Data != c.want {
			t.Errorf("%s: %+q %t %+v, %v\nwant %+q %t %+v", c.name, row.Key, dir, row.Data, err, c.key, c.dir, c.want)
		}
	}
	for _, st := range []webhdfs.FileStatus{
		with(func(s *webhdfs.FileStatus) { s.Type = "FIFO" }),
		with(func(s *webhdfs.FileStatus) { s.Type, s.Permission = webhdfs.TypeFile, "rwx" }),
		with(func(s *webhdfs.FileStatus) { s.Type, s.Length = webhdfs.TypeFile, -1 }),
		with(func(s *webhdfs.FileStatus) { s.Type, s.Replication = webhdfs.TypeFile, -1 }),
		with(func(s *webhdfs.FileStatus) { s.Type, s.ModificationTime = webhdfs.TypeDirectory, math.MaxInt64/1000+1 }),
		with(func(s *webhdfs.FileStatus) { s.Type, s.AccessTime = webhdfs.TypeFile, math.MinInt64/1000-1 }),
	} {
		if _, err := entryOf("p/", &st); !errors.Is(err, source.ErrProtocol) {
			t.Errorf("%+v: %v", st, err)
		}
	}
}
