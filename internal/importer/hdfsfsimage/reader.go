// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"context"
	"fmt"
	"strings"
	"sync/atomic"

	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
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
	unresolved atomic.Int64 // owner and group names the string table does not hold
}

type dirRange = tree.Range[uint32, span]

// Read emits a directory's children in key order, at most chunk rows at a
// time: a wider directory emits its first chunk and then each further
// chunk as a segment, which the order stage reads in parallel and splices
// in place. Directories descend; files and symlinks are leaves (a symlink
// is never followed).
func (r *lister) Read(ctx context.Context, rg dirRange, out *tree.Out[uint32, span, hdfs.Entry]) error {
	s := rg.Seg
	if !rg.InSeg {
		d := &r.ix.nodes[rg.Dir]
		s = span{d.kids, d.kids + d.nkids}
	}
	// end is the end of the chunk from lo: lo+r.chunk can pass 2^32.
	end := func(lo uint32) uint32 { return lo + min(s.hi-lo, r.chunk) }
	hi := end(s.lo)
	if err := r.emit(rg.Prefix, r.ix.kids[s.lo:hi], out); err != nil {
		return err
	}
	if rg.InSeg {
		return nil
	}
	for lo := hi; lo < s.hi; lo = end(lo) {
		if err := out.Seg(span{lo, end(lo)}); err != nil {
			return err
		}
	}
	return nil
}

// emit hands the inodes at positions kids, children of the directory
// keyed prefix, to out as rows. Their keys share one allocation. A key
// longer than any HDFS path (hdfs.MaxPath), which a rename of an ancestor
// can leave, is refused: that bounds the allocation and the tree's depth.
func (r *lister) emit(prefix string, kids []uint32, out *tree.Out[uint32, span, hdfs.Entry]) error {
	n := 0
	for _, k := range kids {
		x := &r.ix.nodes[k]
		l := len(prefix) + len(r.ix.name(x))
		if x.typ == fsimage.TypeDirectory {
			l++
		}
		if l > hdfs.MaxPath {
			return source.Unsupported(fmt.Errorf("hdfs: inode %d: a key of %d bytes, longer than any HDFS path (%d)", x.id, l, hdfs.MaxPath))
		}
		n += l
	}
	var b strings.Builder
	b.Grow(n)
	ends := make([]int, len(kids))
	for i, k := range kids {
		x := &r.ix.nodes[k]
		b.WriteString(prefix)
		b.Write(r.ix.name(x))
		if x.typ == fsimage.TypeDirectory {
			b.WriteByte('/')
		}
		ends[i] = b.Len()
	}
	keys := b.String()
	rows := make([]schema.Row[hdfs.Entry], len(kids))
	at := 0
	for i, k := range kids {
		rows[i].Key = keys[at:ends[i]]
		at = ends[i]
		r.entry(&r.ix.nodes[k], &rows[i].Data)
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
func (r *lister) entry(n *node, e *hdfs.Entry) {
	*e = hdfs.Entry{Mtime: n.mtime * 1000, Inode: int64(n.id), Mode: uint32(n.perm.Mode())}
	switch n.typ {
	case fsimage.TypeDirectory:
		e.Kind = hdfs.KindDir
	case fsimage.TypeSymlink:
		e.Kind, e.LinkTarget = hdfs.KindSymlink, string(r.ix.target(n))
		e.Present = hdfs.HasSize | hdfs.HasLink
	default:
		e.Kind, e.Size, e.Blocks = hdfs.KindFile, n.length, int64(n.blocks)
		e.Present = hdfs.HasSize | hdfs.HasBlocks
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
}
