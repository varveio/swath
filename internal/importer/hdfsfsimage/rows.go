// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"fmt"
	"io"

	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
	"github.com/varveio/swath/internal/importer/sorted"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source/hdfs"
)

// row is one inode, keyed by its path below the root, a directory's with a
// final "/".
type row = schema.Row[hdfs.Entry]

// batchBytes is how many bytes of keys and symlink targets a batch may hold
// before it ends: sorted.BatchRows keys of hdfs.MaxKey would be 256 MiB.
const batchBytes = 4 << 20

// walk is the sorted.Reader of a directory's subtree: depth first, each
// directory's children in key order, which is the order of the whole
// keys, since a directory's own ends in "/".
type walk struct {
	ix      *index
	strings fsimage.StringTable
	stack   []level
	// path is the key of the directory at the top of stack: one buffer for
	// all of them, as the keys of a deep chain add up.
	path []byte
	// unnamed counts the owners and groups the string table does not name.
	unnamed int64
}

// level is a directory being read: its children still to come, and the
// length of its key.
type level struct {
	kids []uint32
	key  int
}

// newWalk reads the directory at position dir, keyed prefix, whose own row
// is not among its rows.
func newWalk(ix *index, strings fsimage.StringTable, dir uint32, prefix string) *walk {
	return &walk{ix: ix, strings: strings, path: []byte(prefix), stack: []level{{ix.children(&ix.nodes[dir]), len(prefix)}}}
}

// Read returns the next rows, up to sorted.BatchRows of them or the one
// that takes the batch to batchBytes.
func (w *walk) Read() ([]row, error) {
	var rows []row
	for size := 0; len(w.stack) > 0 && len(rows) < sorted.BatchRows && size < batchBytes; {
		top := &w.stack[len(w.stack)-1]
		w.path = w.path[:top.key]
		if len(top.kids) == 0 {
			w.stack = w.stack[:len(w.stack)-1]
			continue
		}
		n := &w.ix.nodes[top.kids[0]]
		top.kids = top.kids[1:]
		w.path = append(w.path, w.ix.name(n)...)
		if n.typ == fsimage.TypeDirectory {
			w.path = append(w.path, '/')
			w.stack = append(w.stack, level{w.ix.children(n), len(w.path)})
		}
		if len(w.path) > hdfs.MaxKey {
			return nil, fmt.Errorf("inode %d: a key of %d bytes, over the %d a key may be", n.id, len(w.path), hdfs.MaxKey)
		}
		if rows == nil {
			rows = make([]row, 0, sorted.BatchRows)
		}
		rows = append(rows, row{Key: string(w.path), Data: w.entry(n)})
		size += len(w.path) + len(rows[len(rows)-1].Data.LinkTarget)
	}
	if len(rows) == 0 {
		return nil, io.EOF
	}
	return rows, nil
}

// entry is inode n's row but for its key.
func (w *walk) entry(n *node) hdfs.Entry {
	e := hdfs.Entry{Mtime: n.mtime * 1000, Inode: int64(n.id), Mode: uint32(n.perm.Mode())}
	switch n.typ {
	case fsimage.TypeDirectory:
		e.Kind = hdfs.KindDir
	case fsimage.TypeSymlink:
		e.Kind, e.LinkTarget = hdfs.KindSymlink, string(w.ix.target(n))
		e.Present = hdfs.HasSize | hdfs.HasLink
	default:
		e.Kind, e.Size, e.Blocks = hdfs.KindFile, n.length, int64(n.blocks)
		e.Present = hdfs.HasSize | hdfs.HasBlocks
		if n.flags&striped == 0 {
			e.Repl = uint32(n.repl)
			e.Present |= hdfs.HasReplication
		}
	}
	if n.flags&accessed != 0 {
		e.Atime = n.atime * 1000
		e.Present |= hdfs.HasAtime
	}
	var ok bool
	if e.Owner, ok = w.strings.User(n.perm.User()); ok {
		e.Present |= hdfs.HasOwner
	} else if n.perm.User() != 0 {
		w.unnamed++
	}
	if e.Group, ok = w.strings.Group(n.perm.Group()); ok {
		e.Present |= hdfs.HasGroup
	} else if n.perm.Group() != 0 {
		w.unnamed++
	}
	return e
}

// ascending hands the rows on as they come, having checked that every key
// is past the last.
func ascending(emit func([]row) error) sorted.Order[hdfs.Entry] {
	last := "" // no key is empty
	return sorted.Order[hdfs.Entry]{
		Add: func(rows []row) error {
			for i := range rows {
				if k := rows[i].Key; k <= last {
					return &importer.OrderError{Prev: last, Key: k, Repeat: k == last}
				}
				last = rows[i].Key
			}
			return emit(rows)
		},
		Flush: func() error { return nil },
	}
}
