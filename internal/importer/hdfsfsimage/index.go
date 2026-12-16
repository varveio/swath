// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"bytes"
	"cmp"
	"context"
	"encoding/binary"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync/atomic"
	"time"
	"unsafe"

	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
	"github.com/varveio/swath/internal/source"
)

// node is one inode of the index, 64 bytes.
type node struct {
	id     uint64
	perm   fsimage.Permission
	mtime  int64 // milliseconds since the Unix epoch
	atime  int64
	length int64
	// str is the offset in index.arena of the name and, for a symlink, the
	// target after it, each prefixed by its uvarint length.
	str    uint64
	kids   uint32 // a directory's first child in index.kids
	nkids  uint32
	blocks uint32 // a record holds fewer than 2^32 blocks (the decoder bounds a record at 64 MiB)
	repl   uint16 // Hadoop keeps replication in 11 bits
	typ    fsimage.Type
	flags  flag
}

type flag uint8

const (
	underConstruction flag = 1 << iota
	striped
	listed  // a child in some DirEntry
	entered // the parent of a DirEntry
)

// index is an image's namespace, immutable once built: the inodes in file
// order, every directory's children as one contiguous span of kids in key
// order, and the names in one arena. It holds no pointer per inode, which
// the collector would scan, and nothing proportional to the highest
// inode ID.
type index struct {
	nodes []node
	kids  []uint32
	arena []byte
	root  uint32 // the position of fsimage.RootID
	stats IndexStats
}

// IndexStats describe the building of an index.
type IndexStats struct {
	INodeMs    int64 `json:"inode_ms"` // decoding INODE
	DirMs      int64 `json:"dir_ms"`   // decoding INODE_DIR
	INodes     int64 `json:"inodes"`
	References int64 `json:"references"`          // INODE_REFERENCE entries
	Resolved   int64 `json:"references_resolved"` // directory children reached through a reference
	Bytes      int64 `json:"bytes"`               // the index's memory: inodes, child spans and arena
	SortIDsMs  int64 `json:"sort_ids_ms"`
	LinkMs     int64 `json:"link_ms"`  // attaching the children to their directories
	OrderMs    int64 `json:"order_ms"` // sorting and checking each directory's children
}

// violation fails the import on an image whose namespace is not a tree of
// valid names. Messages name inode IDs, never names; decode prefixes the
// image's path.
func violation(format string, args ...any) error {
	return source.Violation(fmt.Errorf(format, args...))
}

// idPos maps an inode ID to its position in index.nodes, while building.
// A sorted slice of them, not a map: at 10M inodes 152 MiB against a
// map's 212, and the sort finds a repeated ID.
type idPos struct {
	id  uint64
	pos uint32
}

// dstRef is a DstReference: its index in INODE_REFERENCE and the
// position of the inode it refers to.
type dstRef struct{ index, pos uint32 }

// builder holds what building an index needs beside the index.
type builder struct {
	im         *fsimage.Image
	workers    int
	frameBytes int
	ix         *index
	ids        []idPos      // by ID
	dsts       []dstRef     // by index
	listed     atomic.Int64 // the children the directory entries decoded so far name
}

// build decodes im into an index on up to workers goroutines, framing
// batches of about frameBytes.
func build(ctx context.Context, im *fsimage.Image, workers, frameBytes int) (*index, error) {
	b := &builder{im: im, workers: max(workers, 1), frameBytes: frameBytes, ix: &index{}}
	if err := b.inodes(ctx); err != nil {
		return nil, err
	}
	if err := b.references(ctx); err != nil {
		return nil, err
	}
	if err := b.dirs(ctx); err != nil {
		return nil, err
	}
	if err := b.order(ctx); err != nil {
		return nil, err
	}
	ix := b.ix
	ix.stats.Bytes = int64(len(ix.nodes))*int64(unsafe.Sizeof(node{})) + int64(len(ix.kids))*4 + int64(len(ix.arena))
	return ix, nil
}

// inodeChunk is the inodes of one frame batch, its arena offsets its own.
type inodeChunk struct {
	nodes []node
	arena []byte
}

func (c *inodeChunk) add(n *fsimage.INode) error {
	if math.MinInt64/1000 > min(n.ModTime, n.AccessTime) || max(n.ModTime, n.AccessTime) > math.MaxInt64/1000 {
		return violation("inode %d: a time outside the range of microseconds", n.ID)
	}
	if n.Replication > math.MaxUint16 {
		return violation("inode %d: replication %d", n.ID, n.Replication)
	}
	x := node{id: n.ID, perm: n.Perm, mtime: n.ModTime, atime: n.AccessTime, length: n.Length,
		str: uint64(len(c.arena)), blocks: uint32(n.Blocks), repl: uint16(n.Replication), typ: n.Type}
	if n.UnderConstruction {
		x.flags |= underConstruction
	}
	if n.Striped {
		x.flags |= striped
	}
	c.arena = binary.AppendUvarint(c.arena, uint64(len(n.Name)))
	c.arena = append(c.arena, n.Name...)
	if n.Type == fsimage.TypeSymlink {
		c.arena = binary.AppendUvarint(c.arena, uint64(len(n.Target)))
		c.arena = append(c.arena, n.Target...)
	}
	c.nodes = append(c.nodes, x)
	return nil
}

// inodes decodes INODE into the index's nodes and arena, then sorts their
// IDs, refusing a repeated one.
func (b *builder) inodes(ctx context.Context) error {
	h, err := b.im.INodeHeader()
	if err != nil {
		return err
	}
	if h.Count > math.MaxUint32 {
		return source.Unsupported(fmt.Errorf("%d inodes: at most %d are supported", h.Count, uint32(math.MaxUint32)))
	}
	start := time.Now()
	chunks, err := decodeSection(ctx, b.im, fsimage.SectionINode, b.workers, b.frameBytes, func(f *fsimage.Frames) (inodeChunk, error) {
		var c inodeChunk
		var n fsimage.INode
		for i := range f.Len() {
			if err := fsimage.DecodeINode(f.Record(i), &n); err != nil {
				return c, fmt.Errorf("INODE record %d: %w", f.First+uint64(i), err)
			}
			if err := c.add(&n); err != nil {
				return c, err
			}
		}
		return c, nil
	})
	b.ix.stats.INodeMs = time.Since(start).Milliseconds()
	if err != nil {
		return err
	}
	var count, size int
	for _, c := range chunks {
		count += len(c.nodes)
		size += len(c.arena)
	}
	// fsimage held the records to h.Count.
	ix := b.ix
	ix.nodes, ix.arena = make([]node, 0, count), make([]byte, 0, size)
	for i := range chunks {
		base := uint64(len(ix.arena))
		for _, n := range chunks[i].nodes {
			n.str += base
			ix.nodes = append(ix.nodes, n)
		}
		ix.arena = append(ix.arena, chunks[i].arena...)
		chunks[i] = nil
	}
	ix.stats.INodes = int64(count)

	start = time.Now()
	b.ids = make([]idPos, count)
	for i := range ix.nodes {
		b.ids[i] = idPos{ix.nodes[i].id, uint32(i)}
	}
	slices.SortFunc(b.ids, func(x, y idPos) int { return cmp.Compare(x.id, y.id) })
	for i := 1; i < len(b.ids); i++ {
		if b.ids[i].id == b.ids[i-1].id {
			return violation("inode ID %d appears twice", b.ids[i].id)
		}
	}
	ix.stats.SortIDsMs = time.Since(start).Milliseconds()
	root, ok := b.pos(fsimage.RootID)
	if !ok || ix.nodes[root].typ != fsimage.TypeDirectory {
		return violation("the image has no root directory (inode %d)", fsimage.RootID)
	}
	ix.root = root
	return nil
}

// pos is the position of inode id.
func (b *builder) pos(id uint64) (uint32, bool) {
	i, ok := slices.BinarySearchFunc(b.ids, id, func(x idPos, id uint64) int { return cmp.Compare(x.id, id) })
	if !ok {
		return 0, false
	}
	return b.ids[i].pos, true
}

// references decodes INODE_REFERENCE: a DstReference stands for a child
// renamed under a snapshot, a WithName reference for its old name, which
// only snapshot diffs name and which is counted, not held. An inode has
// one DstReference at most (its WithCount's): more than inodes are
// refused before they are held.
func (b *builder) references(ctx context.Context) error {
	return b.im.References(ctx, func(i uint32, r *fsimage.Reference) error {
		b.ix.stats.References++
		if !r.HasDstSnapshot {
			return nil
		}
		pos, ok := b.pos(r.ReferredID)
		if !ok {
			return violation("a reference refers to inode %d, which the image does not hold", r.ReferredID)
		}
		if len(b.dsts) == len(b.ix.nodes) {
			return violation("INODE_REFERENCE holds more rename destinations than the image holds inodes")
		}
		b.dsts = append(b.dsts, dstRef{i, pos})
		return nil
	})
}

// dirChunk is the directory entries of one frame batch: each parent with the
// number of its children, which follow one another in kids.
type dirChunk struct {
	dirs     []dirSpan
	kids     []uint32
	resolved int64
}

type dirSpan struct{ parent, n uint32 }

func (b *builder) addDir(c *dirChunk, e *fsimage.DirEntry) error {
	p, ok := b.pos(e.Parent)
	if !ok {
		return violation("a directory entry names parent %d, which the image does not hold", e.Parent)
	}
	if t := b.ix.nodes[p].typ; t != fsimage.TypeDirectory {
		return violation("inode %d, a %s, has children", e.Parent, t)
	}
	// Every inode but the root is listed once at most (dirs checks which):
	// more children than inodes are refused before they are held.
	n := len(e.Children) + len(e.RefChildren)
	if b.listed.Add(int64(n)) > int64(len(b.ix.nodes)) {
		return violation("INODE_DIR lists more children than the image holds inodes")
	}
	for _, id := range e.Children {
		k, ok := b.pos(id)
		if !ok {
			return violation("directory %d names child %d, which the image does not hold", e.Parent, id)
		}
		c.kids = append(c.kids, k)
	}
	for _, r := range e.RefChildren {
		if int64(r) >= b.ix.stats.References {
			return violation("directory %d names reference %d of %d", e.Parent, r, b.ix.stats.References)
		}
		i, ok := slices.BinarySearchFunc(b.dsts, r, func(d dstRef, r uint32) int { return cmp.Compare(d.index, r) })
		if !ok {
			return violation("directory %d names reference %d, which is no rename destination", e.Parent, r)
		}
		c.kids = append(c.kids, b.dsts[i].pos)
	}
	c.resolved += int64(len(e.RefChildren))
	c.dirs = append(c.dirs, dirSpan{p, uint32(n)})
	return nil
}

// dirs decodes INODE_DIR and attaches each directory's children to it,
// refusing a directory with two entries and an inode listed twice or
// as the root's ancestor.
func (b *builder) dirs(ctx context.Context) error {
	// A record lists each inode once at most and each rename destination
	// once at most (a WithName reference is no child, and they are not
	// counted against the inodes): what was decoded bounds what a record
	// may hold, before it is held.
	maxChildren, maxRefs := len(b.ix.nodes), len(b.dsts)
	start := time.Now()
	chunks, err := decodeSection(ctx, b.im, fsimage.SectionINodeDir, b.workers, b.frameBytes, func(f *fsimage.Frames) (dirChunk, error) {
		// A directory has one entry at most (refused below if two): more
		// entries than inodes are refused before they are held.
		if f.First+uint64(f.Len()) > uint64(len(b.ix.nodes)) {
			return dirChunk{}, violation("INODE_DIR holds more entries than the image holds inodes")
		}
		var c dirChunk
		var e fsimage.DirEntry
		for i := range f.Len() {
			if err := fsimage.DecodeDirEntry(f.Record(i), &e, maxChildren, maxRefs); err != nil {
				return c, fmt.Errorf("INODE_DIR record %d: %w", f.First+uint64(i), err)
			}
			if err := b.addDir(&c, &e); err != nil {
				return c, err
			}
		}
		return c, nil
	})
	b.ix.stats.DirMs = time.Since(start).Milliseconds()
	if err != nil {
		return err
	}
	start = time.Now()
	ix := b.ix
	var total int
	for _, c := range chunks {
		total += len(c.kids)
		ix.stats.Resolved += c.resolved
	}
	ix.kids = make([]uint32, 0, total)
	for i := range chunks {
		at := 0
		for _, s := range chunks[i].dirs {
			p := &ix.nodes[s.parent]
			if p.flags&entered != 0 {
				return violation("directory %d has two entries", p.id)
			}
			p.flags |= entered
			p.kids, p.nkids = uint32(len(ix.kids)), s.n
			for _, k := range chunks[i].kids[at : at+int(s.n)] {
				c := &ix.nodes[k]
				switch {
				case k == ix.root:
					return violation("the root is a child of directory %d", p.id)
				case c.flags&listed != 0:
					return violation("inode %d is listed under two directories", c.id)
				}
				c.flags |= listed
				ix.kids = append(ix.kids, k)
			}
			at += int(s.n)
		}
		chunks[i] = nil
	}
	b.ids, b.dsts = nil, nil
	ix.stats.LinkMs = time.Since(start).Milliseconds()
	return nil
}

// order sorts every directory's children by key, checking their names.
// Each inode is listed at most once, so a child is checked once. Every
// directory is checked, also one only a snapshot keeps: Hadoop writes no
// invalid name anywhere, so one is the image's damage, and refusing it
// needs no pass to find what the root reaches.
func (b *builder) order(ctx context.Context) error {
	start := time.Now()
	ix := b.ix
	g, ctx := errgroup.WithContext(ctx)
	g.SetLimit(b.workers)
	// Directories are handed out in runs of about this many children.
	const run = 1 << 16
	for hi := 0; hi < len(ix.nodes); {
		lo, n := hi, 0
		for hi < len(ix.nodes) && n < run {
			n += int(ix.nodes[hi].nkids)
			hi++
		}
		end := hi
		g.Go(func() error {
			for i := lo; i < end; i++ {
				if ix.nodes[i].nkids == 0 {
					continue
				}
				if err := ctx.Err(); err != nil {
					return err
				}
				if err := ix.sortDir(&ix.nodes[i]); err != nil {
					return err
				}
			}
			return nil
		})
	}
	err := g.Wait()
	ix.stats.OrderMs = time.Since(start).Milliseconds()
	return err
}

// sortDir sorts directory d's children by key and refuses an invalid or
// repeated name. A file and a directory of one name have different keys
// (x, x/) that need not be adjacent, so each directory's name is looked up
// as a file's too.
func (ix *index) sortDir(d *node) error {
	span := ix.children(d)
	for _, k := range span {
		name := ix.name(&ix.nodes[k])
		if len(name) == 0 || bytes.IndexByte(name, '/') >= 0 || bytes.IndexByte(name, 0) >= 0 || string(name) == "." || string(name) == ".." {
			return violation("inode %d in directory %d: an empty name, a name holding '/' or NUL, or . or ..", ix.nodes[k].id, d.id)
		}
	}
	slices.SortFunc(span, ix.compare)
	for i, k := range span {
		c := &ix.nodes[k]
		dup := i > 0 && ix.compare(span[i-1], k) == 0
		if !dup && c.typ == fsimage.TypeDirectory {
			_, dup = ix.find(span, ix.name(c), false)
		}
		if dup {
			return violation("directory %d holds two children of the name of inode %d", d.id, c.id)
		}
	}
	return nil
}

// name is n's name.
func (ix *index) name(n *node) []byte {
	l, k := binary.Uvarint(ix.arena[n.str:])
	return ix.arena[n.str+uint64(k) : n.str+uint64(k)+l]
}

// target is symlink n's target.
func (ix *index) target(n *node) []byte {
	l, k := binary.Uvarint(ix.arena[n.str:])
	at := n.str + uint64(k) + l
	l, k = binary.Uvarint(ix.arena[at:])
	return ix.arena[at+uint64(k) : at+uint64(k)+l]
}

// compare orders the inodes at positions x and y by key: name, and "/"
// after a directory's.
func (ix *index) compare(x, y uint32) int {
	a, b := &ix.nodes[x], &ix.nodes[y]
	return compareKey(ix.name(a), a.typ == fsimage.TypeDirectory, ix.name(b), b.typ == fsimage.TypeDirectory)
}

// compareKey compares the keys name+"/" (dir) or name in unsigned byte
// order: a-b < a.b < a/ < a0.
func compareKey(a []byte, adir bool, b []byte, bdir bool) int {
	n := min(len(a), len(b))
	if c := bytes.Compare(a[:n], b[:n]); c != 0 {
		return c
	}
	// One name is a prefix of the other: compare what follows it.
	return cmp.Compare(keyByte(a, n, adir), keyByte(b, n, bdir))
}

// keyByte is the byte at i of the key of name, -1 past its end.
func keyByte(name []byte, i int, dir bool) int {
	switch {
	case i < len(name):
		return int(name[i])
	case i == len(name) && dir:
		return '/'
	}
	return -1
}

// find looks name up among the sorted children span, as a directory's
// (dir) or as another entry's.
func (ix *index) find(span []uint32, name []byte, dir bool) (uint32, bool) {
	i, ok := slices.BinarySearchFunc(span, name, func(k uint32, name []byte) int {
		n := &ix.nodes[k]
		return compareKey(ix.name(n), n.typ == fsimage.TypeDirectory, name, dir)
	})
	if !ok {
		return 0, false
	}
	return span[i], true
}

// children is directory d's children, in key order.
func (ix *index) children(d *node) []uint32 { return ix.kids[d.kids : d.kids+d.nkids] }

// lookup returns the directory whose key is prefix ("" for the root,
// "a/b/" below it).
func (ix *index) lookup(prefix string) (uint32, bool) {
	at := ix.root
	for rest := prefix; rest != ""; {
		name, after, _ := strings.Cut(rest, "/")
		k, ok := ix.find(ix.children(&ix.nodes[at]), []byte(name), true)
		if !ok {
			return 0, false
		}
		at, rest = k, after
	}
	return at, true
}

// Tally counts a subtree's inodes below its directory.
type Tally struct {
	Files             int64 `json:"files"`
	Dirs              int64 `json:"dirs"`
	Symlinks          int64 `json:"symlinks"`
	UnderConstruction int64 `json:"under_construction"`
	Striped           int64 `json:"striped"`
	WidestDir         int64 `json:"widest_dir"` // the most children of one directory, the top one's included
}

// Entries is the number of rows the subtree lists.
func (t Tally) Entries() int64 { return t.Files + t.Dirs + t.Symlinks }

// tally counts the subtree below directory at.
func (ix *index) tally(at uint32) Tally {
	var t Tally
	stack := []uint32{at}
	for len(stack) > 0 {
		d := &ix.nodes[stack[len(stack)-1]]
		stack = stack[:len(stack)-1]
		t.WidestDir = max(t.WidestDir, int64(d.nkids))
		for _, k := range ix.children(d) {
			n := &ix.nodes[k]
			switch n.typ {
			case fsimage.TypeDirectory:
				t.Dirs++
				stack = append(stack, k)
			case fsimage.TypeSymlink:
				t.Symlinks++
			default:
				t.Files++
				if n.flags&underConstruction != 0 {
					t.UnderConstruction++
				}
				if n.flags&striped != 0 {
					t.Striped++
				}
			}
		}
	}
	return t
}
