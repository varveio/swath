// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"context"
	"sync/atomic"
	"unicode/utf8"

	"github.com/varveio/swath/internal/importer/hdfs/fsimage"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/tree"
)

// span is a segment of a wide directory: the positions [lo, hi) of
// index.kids, within the directory's span.
type span struct{ lo, hi uint32 }

// lister reads the index as a tree: a range is a directory's position in
// index.nodes, or a segment of one.
type lister struct {
	ix         *index
	strings    fsimage.StringTable
	chunk      uint32
	rows       atomic.Int64 // rows handed on
	unresolved atomic.Int64 // rows whose owner or group the string table does not hold
}

type rng = tree.Range[uint32, span]

// Read emits a directory's children in key order, at most chunk rows at a
// time: a wider directory emits its first chunk and then each further
// chunk as a segment, which the order stage reads in parallel and splices
// in place. Directories descend; files and symlinks are leaves (a symlink
// is never followed).
func (r *lister) Read(ctx context.Context, rg rng, out *tree.Out[uint32, span, hdfs.Entry]) error {
	if err := ctx.Err(); err != nil {
		return err
	}
	s := rg.Seg
	if !rg.InSeg {
		d := &r.ix.nodes[rg.Dir]
		s = span{d.kids, d.kids + d.nkids}
	}
	hi := min(s.hi, s.lo+r.chunk)
	if err := r.emit(rg.Prefix, r.ix.kids[s.lo:hi], out); err != nil {
		return err
	}
	if rg.InSeg {
		return nil
	}
	for lo := hi; lo < s.hi; lo += r.chunk {
		if err := out.Seg(span{lo, min(s.hi, lo+r.chunk)}); err != nil {
			return err
		}
	}
	return nil
}

// emit hands the inodes at positions kids, children of the directory
// keyed prefix, to out as rows. Their keys share one allocation.
func (r *lister) emit(prefix string, kids []uint32, out *tree.Out[uint32, span, hdfs.Entry]) error {
	n := 0
	for _, k := range kids {
		n += len(prefix) + len(r.ix.name(&r.ix.nodes[k])) + 1
	}
	buf := make([]byte, 0, n)
	ends := make([]int, len(kids))
	for i, k := range kids {
		x := &r.ix.nodes[k]
		buf = append(append(buf, prefix...), r.ix.name(x)...)
		if x.typ == fsimage.TypeDirectory {
			buf = append(buf, '/')
		}
		ends[i] = len(buf)
	}
	keys := string(buf)
	rows := make([]schema.Row[hdfs.Entry], len(kids))
	at := 0
	for i, k := range kids {
		rows[i].Key = keys[at:ends[i]]
		at = ends[i]
		if err := r.entry(&r.ix.nodes[k], &rows[i].Data); err != nil {
			return err
		}
	}
	i := 0
	err := out.Rows(rows, func(*schema.Row[hdfs.Entry]) (uint32, tree.Walk) {
		k := kids[i]
		i++
		if r.ix.nodes[k].typ == fsimage.TypeDirectory {
			return k, tree.Descend
		}
		return 0, tree.Leaf
	})
	if err == nil {
		r.rows.Add(int64(len(kids)))
	}
	return err
}

// entry fills e from inode n.
func (r *lister) entry(n *node, e *hdfs.Entry) error {
	*e = hdfs.Entry{Mtime: n.mtime * 1000, Inode: int64(n.id), Mode: uint32(n.perm.Mode()), Present: hdfs.HasSize}
	switch n.typ {
	case fsimage.TypeDirectory:
		e.Kind, e.Present = hdfs.KindDir, 0
	case fsimage.TypeSymlink:
		e.Kind, e.LinkTarget = hdfs.KindSymlink, string(r.ix.target(n))
		e.Present |= hdfs.HasLink
	default:
		e.Kind, e.Size, e.Blocks = hdfs.KindFile, n.length, int64(n.blocks)
		e.Present |= hdfs.HasBlocks
		if n.flags&striped == 0 {
			e.Repl = uint32(n.repl)
			e.Present |= hdfs.HasReplication
		}
	}
	if n.typ != fsimage.TypeDirectory && n.atime != 0 {
		e.Atime = n.atime * 1000
		e.Present |= hdfs.HasAtime
	}
	var ok bool
	if e.Owner, ok = r.strings.User(n.perm.User()); ok {
		e.Present |= hdfs.HasOwner
	} else if n.perm.User() != 0 {
		r.unresolved.Add(1)
	}
	if e.Group, ok = r.strings.Group(n.perm.Group()); ok {
		e.Present |= hdfs.HasGroup
	} else if n.perm.Group() != 0 {
		r.unresolved.Add(1)
	}
	if !utf8.ValidString(e.Owner) || !utf8.ValidString(e.Group) {
		return violation("inode %d: its owner or group is not UTF-8", n.id)
	}
	return nil
}
