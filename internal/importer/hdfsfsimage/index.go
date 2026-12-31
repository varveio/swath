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

	"golang.org/x/sync/errgroup"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
	"github.com/varveio/swath/internal/source/hdfs"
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
	striped  flag = 1 << iota
	listed        // a child in some DirEntry
	entered       // the parent of a DirEntry
	accessed      // the image gives its atime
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
}

// malformed refuses an image whose namespace is not a tree of valid names.
// Messages name inode IDs, never names.
func malformed(format string, args ...any) error {
	return fmt.Errorf("%w: "+format, append([]any{importer.ErrMalformed}, args...)...)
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
	refs       int64        // the entries of INODE_REFERENCE
	listed     atomic.Int64 // the children the directory entries decoded so far name
}

// build decodes im into an index on up to workers goroutines, framing
// batches of about frameBytes.
func build(ctx context.Context, im *fsimage.Image, workers, frameBytes int) (*index, error) {
	b := &builder{im: im, workers: workers, frameBytes: frameBytes, ix: &index{}}
	if err := b.build(ctx); err != nil {
		return nil, err
	}
	return b.ix, nil
}

// build runs the steps, looking at ctx between them.
func (b *builder) build(ctx context.Context) error {
	for _, step := range []func(context.Context) error{b.inodes, b.sortIDs, b.references, b.dirs, b.order} {
		if err := ctx.Err(); err != nil {
			return err
		}
		if err := step(ctx); err != nil {
			return err
		}
	}
	return nil
}

// frameBytes is the size of a batch of records decoded at once; tests
// shrink it.
const frameBytes = 4 << 20

// decodeSection frames section name (fsimage.Image.Frames) in batches of
// about frameBytes and decodes them with dec on up to workers goroutines
// beside the framer. The chunks come back in file order. It stops at the
// first error.
func decodeSection[C any](ctx context.Context, im *fsimage.Image, name string, workers, frameBytes int, dec func(*fsimage.Frames) (C, error)) ([]*C, error) {
	var out []*C
	g, gctx := errgroup.WithContext(ctx)
	g.SetLimit(workers)
	ferr := im.Frames(gctx, name, frameBytes, func(f *fsimage.Frames) error {
		c := new(C)
		out = append(out, c)
		// Blocks while every worker is busy: one batch at most is framed
		// ahead of those being decoded.
		g.Go(func() (err error) {
			*c, err = dec(f)
			return err
		})
		return gctx.Err()
	})
	if err := cmp.Or(g.Wait(), ferr); err != nil {
		return nil, err
	}
	return out, nil
}

// inodeChunk is the inodes of one frame batch, its arena offsets its own.
type inodeChunk struct {
	nodes []node
	arena []byte
}

// add appends n, its name and target held to hdfs.MaxPathBytes before they are kept:
// the decoder bounds a record at 64 MiB, and an inode the root does not
// reach is held too.
func (c *inodeChunk) add(n *fsimage.INode) error {
	if len(n.Name) > hdfs.MaxPathBytes {
		return malformed("inode %d: a name of %d bytes, over the %d of the longest path HDFS takes", n.ID, len(n.Name), hdfs.MaxPathBytes)
	}
	if len(n.Target) > hdfs.MaxPathBytes {
		return malformed("inode %d: a symlink target of %d bytes, over the %d of the longest path HDFS takes", n.ID, len(n.Target), hdfs.MaxPathBytes)
	}
	if math.MinInt64/1000 > min(n.ModTime, n.AccessTime) || max(n.ModTime, n.AccessTime) > math.MaxInt64/1000 {
		return malformed("inode %d: a time outside the range of microseconds", n.ID)
	}
	if n.Replication > math.MaxUint16 {
		return malformed("inode %d: replication %d", n.ID, n.Replication)
	}
	x := node{id: n.ID, perm: n.Perm, mtime: n.ModTime, atime: n.AccessTime, length: n.Length,
		str: uint64(len(c.arena)), blocks: uint32(n.Blocks), repl: uint16(n.Replication), typ: n.Type}
	if n.Striped {
		x.flags |= striped
	}
	if n.HasAccessTime {
		x.flags |= accessed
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

// inodes decodes INODE into the index's nodes and arena.
func (b *builder) inodes(ctx context.Context) error {
	h, err := b.im.INodeHeader()
	if err != nil {
		return err
	}
	if h.Count > math.MaxUint32 {
		return fmt.Errorf("%d inodes: at most %d are supported", h.Count, uint32(math.MaxUint32))
	}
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
	return nil
}

// sortIDs sorts the inodes' IDs, refusing a repeated one, and finds the
// root.
func (b *builder) sortIDs(context.Context) error {
	ix := b.ix
	b.ids = make([]idPos, len(ix.nodes))
	for i := range ix.nodes {
		b.ids[i] = idPos{ix.nodes[i].id, uint32(i)}
	}
	slices.SortFunc(b.ids, func(x, y idPos) int { return cmp.Compare(x.id, y.id) })
	for i := 1; i < len(b.ids); i++ {
		if b.ids[i].id == b.ids[i-1].id {
			return malformed("inode ID %d appears twice", b.ids[i].id)
		}
	}
	root, ok := b.pos(fsimage.RootID)
	if !ok || ix.nodes[root].typ != fsimage.TypeDirectory {
		return malformed("the image has no root directory (inode %d)", fsimage.RootID)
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
		b.refs++
		if !r.HasDstSnapshot {
			return nil
		}
		pos, ok := b.pos(r.ReferredID)
		if !ok {
			return malformed("a reference refers to inode %d, which the image does not hold", r.ReferredID)
		}
		if len(b.dsts) == len(b.ix.nodes) {
			return malformed("INODE_REFERENCE holds more rename destinations than the image holds inodes")
		}
		b.dsts = append(b.dsts, dstRef{i, pos})
		return nil
	})
}

// dirChunk is the directory entries of one frame batch: each parent with the
// number of its children, which follow one another in kids.
type dirChunk struct {
	dirs []dirSpan
	kids []uint32
}

type dirSpan struct{ parent, n uint32 }

func (b *builder) addDir(c *dirChunk, e *fsimage.DirEntry) error {
	p, ok := b.pos(e.Parent)
	if !ok {
		return malformed("a directory entry names parent %d, which the image does not hold", e.Parent)
	}
	if t := b.ix.nodes[p].typ; t != fsimage.TypeDirectory {
		return malformed("inode %d, a %s, has children", e.Parent, t)
	}
	// Every inode but the root is listed once at most (dirs checks which):
	// more children than inodes are refused before they are held.
	n := len(e.Children) + len(e.RefChildren)
	if b.listed.Add(int64(n)) > int64(len(b.ix.nodes)) {
		return malformed("INODE_DIR lists more children than the image holds inodes")
	}
	for _, id := range e.Children {
		k, ok := b.pos(id)
		if !ok {
			return malformed("directory %d names child %d, which the image does not hold", e.Parent, id)
		}
		c.kids = append(c.kids, k)
	}
	for _, r := range e.RefChildren {
		if int64(r) >= b.refs {
			return malformed("directory %d names reference %d of %d", e.Parent, r, b.refs)
		}
		i, ok := slices.BinarySearchFunc(b.dsts, r, func(d dstRef, r uint32) int { return cmp.Compare(d.index, r) })
		if !ok {
			return malformed("directory %d names reference %d, which is no rename destination", e.Parent, r)
		}
		c.kids = append(c.kids, b.dsts[i].pos)
	}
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
	chunks, err := decodeSection(ctx, b.im, fsimage.SectionINodeDir, b.workers, b.frameBytes, func(f *fsimage.Frames) (dirChunk, error) {
		// A directory has one entry at most (refused below if two): more
		// entries than inodes are refused before they are held.
		if f.First+uint64(f.Len()) > uint64(len(b.ix.nodes)) {
			return dirChunk{}, malformed("INODE_DIR holds more entries than the image holds inodes")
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
	if err != nil {
		return err
	}
	ix := b.ix
	var total int
	for _, c := range chunks {
		total += len(c.kids)
	}
	ix.kids = make([]uint32, 0, total)
	for i := range chunks {
		at := 0
		for _, s := range chunks[i].dirs {
			p := &ix.nodes[s.parent]
			if p.flags&entered != 0 {
				return malformed("directory %d has two entries", p.id)
			}
			p.flags |= entered
			p.kids, p.nkids = uint32(len(ix.kids)), s.n
			for _, k := range chunks[i].kids[at : at+int(s.n)] {
				c := &ix.nodes[k]
				switch {
				case k == ix.root:
					return malformed("the root is a child of directory %d", p.id)
				case c.flags&listed != 0:
					return malformed("inode %d is listed under two directories", c.id)
				}
				c.flags |= listed
				ix.kids = append(ix.kids, k)
			}
			at += int(s.n)
		}
		chunks[i] = nil
	}
	b.ids, b.dsts = nil, nil
	return nil
}

// order sorts every directory's children by key, checking their names.
// Each inode is listed at most once, so a child is checked once. Every
// directory is checked, also one only a snapshot keeps: Hadoop writes no
// invalid name anywhere, so one is the image's damage, and refusing it
// needs no pass to find what the root reaches.
func (b *builder) order(ctx context.Context) error {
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
			return malformed("inode %d in directory %d: an empty name, a name holding '/' or NUL, or . or ..", ix.nodes[k].id, d.id)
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
			return malformed("directory %d holds two children of the name of inode %d", d.id, c.id)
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

// Tally counts the inodes below a directory.
type Tally struct {
	Files    int64 `json:"files"`
	Dirs     int64 `json:"dirs"`
	Symlinks int64 `json:"symlinks"`
}

func (t Tally) total() int64 { return t.Files + t.Dirs + t.Symlinks }

// tally counts the inodes below directory at, and refuses files whose
// lengths sum past what a dataset's total holds (dataset.AddObjectBytes)
// before any row is encoded.
func (ix *index) tally(ctx context.Context, at uint32) (Tally, error) {
	var t Tally
	var size int64
	stack := []uint32{at}
	for len(stack) > 0 {
		if err := ctx.Err(); err != nil {
			return t, err
		}
		d := &ix.nodes[stack[len(stack)-1]]
		stack = stack[:len(stack)-1]
		for _, k := range ix.children(d) {
			switch n := &ix.nodes[k]; n.typ {
			case fsimage.TypeDirectory:
				t.Dirs++
				stack = append(stack, k)
			case fsimage.TypeSymlink:
				t.Symlinks++
			default:
				var err error
				if size, err = dataset.AddObjectBytes(size, n.length); err != nil {
					return t, malformed("%v", err) // the image is at fault: no cause of its own
				}
				t.Files++
			}
		}
	}
	return t, nil
}
