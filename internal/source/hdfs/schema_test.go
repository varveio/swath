// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"testing"

	"github.com/varveio/swath/internal/schema"
)

// TestEntryCodec: an entry survives the spill encoding with every value,
// present or not, decoded into one reused Entry (nothing of the previous
// row stays), and a decode of a truncated encoding fails.
func TestEntryCodec(t *testing.T) {
	var got Entry
	for _, want := range []Entry{
		{Kind: KindDir, Mtime: 1, Inode: 16386, Mode: 0o1777, Owner: "hdfs", Group: "supergroup", Present: HasOwner | HasGroup},
		{Kind: KindFile, Size: 268436746, Mtime: -5, Atime: 7, Inode: -1, Blocks: 3, Mode: 0o644, Repl: 512, Owner: "\xff",
			Present: HasSize | HasBlocks | HasReplication | HasAtime | HasOwner},
		{Kind: KindSymlink, Mtime: 4, Inode: 16388, Mode: 0o777, LinkTarget: "../a/\x00f1", Group: "", Present: HasSize | HasLink | HasGroup},
	} {
		b := Schema.Codec.Append(nil, &want)
		d := schema.NewDecoder(b)
		Schema.Codec.Decode(d, &got)
		if d.Err() != nil || d.Len() != 0 || got != want {
			t.Fatalf("decoded %+v (err %v, %d left), want %+v", got, d.Err(), d.Len(), want)
		}
		d = schema.NewDecoder(b[:len(b)-1])
		var cut Entry
		Schema.Codec.Decode(d, &cut)
		if d.Err() == nil {
			t.Fatalf("%+v: a truncated encoding decoded", want)
		}
	}
}

// TestEntryBytes: a directory's logical bytes are its kind's name, its
// owner and 8 + 8 + 4 for mtime, inode and mode; a file adds 8 for each of
// size, blocks and atime and 4 for its replication.
func TestEntryBytes(t *testing.T) {
	dir := Entry{Kind: KindDir, Owner: "hdfs", Present: HasOwner}
	file := Entry{Kind: KindFile, Present: HasSize | HasBlocks | HasAtime | HasReplication}
	if got, want := entryBytes(&dir), int64(len("dir")+len("hdfs")+20); got != want {
		t.Errorf("directory: %d, want %d", got, want)
	}
	if got, want := entryBytes(&file), int64(len("file")+20+3*8+4); got != want {
		t.Errorf("file: %d, want %d", got, want)
	}
}
