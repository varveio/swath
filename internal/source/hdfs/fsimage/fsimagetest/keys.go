// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimagetest

import (
	"cmp"
	"errors"
	"fmt"
	"hash/fnv"
	"io"
	"iter"
	"slices"
	"strings"
)

// KeyTree describes a namespace built from object-store keys: every key is
// a file at that path and every proper prefix ending in '/' a directory,
// created once; a key ending in '/' is a directory and nothing else (empty
// unless other keys are under it).
//
// Keys an HDFS namespace cannot hold are skipped and counted, never mapped:
// a key with a segment that is empty (a//b, /a), ".", "..", holds ':', or
// is ".reserved" at the root, which Hadoop refuses in a path
// (DFSUtil.isValidName, FSDirectory.isReservedName); and a key under a key
// that is a file (a, then a/b or a/), where the file wins because byte
// order meets it first.
//
// Inode IDs ascend from RootID in key order, directories numbered when
// first met. Each directory lists its children in Hadoop's order, signed
// bytes (DFSUtilClient.compareBytes), which is not key order for a name
// with a byte above 0x7f or a sibling sorting between "a" and "a/". Every
// inode's metadata is KeyMeta of its path; WriteKeys sets o.NameSystem's
// generation stamps and last block ID, and o.Strings, to match.
type KeyTree struct {
	Options
	// Keys yields keys in strictly ascending byte order. WriteKeys ranges
	// over it three times: to count the inodes for the INODE header, to
	// write the inodes and to write the directory entries. It holds only
	// the children of the directories open on the current path.
	Keys iter.Seq[string]
	// Visit, if not nil, is called for every inode but the root, in byte
	// order of path; a directory's path ends in '/'.
	Visit func(path string, dir bool, m Meta)
}

// KeyStats describes what WriteKeys wrote.
type KeyStats struct {
	// Keys counts the keys read, skipped ones included.
	Keys int
	// Invalid and UnderFile count the keys skipped (see KeyTree).
	Invalid, UnderFile int
	// Dirs excludes the root.
	Dirs, Files int
	Blocks      int
	Length      uint64
	Summary     Summary
}

// INodes is the number of inodes, the root included.
func (s *KeyStats) INodes() int { return 1 + s.Dirs + s.Files }

// The block layout of a key namespace: Hadoop's default block size, its
// first block ID and generation stamp after format.
const (
	keyBlockSize = 128 << 20
	firstBlockID = 1<<30 + 1
	firstGenSt   = 1001
)

// WriteKeys streams the namespace t describes to w.
func WriteKeys(w io.Writer, t KeyTree) (KeyStats, error) {
	var st KeyStats
	err := walkKeys(t.Keys, &st, false, func(path, _ string, _ uint64, dir bool) error {
		if dir {
			st.Dirs++
			return nil
		}
		m := KeyMeta(path, false)
		st.Files++
		st.Blocks += numBlocks(m.Size)
		st.Length += m.Size
		return nil
	}, nil)
	if err != nil {
		return st, err
	}
	o := t.Options
	o.NameSystem.GenstampV1 = firstGenSt - 1
	o.NameSystem.GenstampV2 = firstGenSt - 1 + uint64(st.Blocks)
	o.NameSystem.LastAllocatedBlockID = firstBlockID - 1 + uint64(st.Blocks)
	o.StringMaskBits = MaskBits
	o.Strings = nil
	for i, u := range keyUsers {
		o.Strings = append(o.Strings, String{Key(UserOrdinal, uint32(i+1)), u})
	}
	for i, g := range keyGroups {
		o.Strings = append(o.Strings, String{Key(GroupOrdinal, uint32(i+1)), g})
	}
	wr, err := NewWriter(w, o)
	if err != nil {
		return st, err
	}
	n := uint64(st.INodes())
	if err := wr.INodeHeader(RootID+n-1, n); err != nil {
		return st, err
	}
	root := KeyMeta("", true)
	if err := wr.INode(&INode{ID: RootID, Type: Directory, ModTime: root.ModTime, Perm: root.perm(),
		NSQuota: 1<<63 - 1, DSQuota: -1}); err != nil {
		return st, err
	}

	// The inodes, numbered as the count numbered them.
	var again KeyStats
	var blocks []Block
	nextBlock := 0
	f := INode{Type: File, Replication: 3, PreferredBlockSize: keyBlockSize}
	d := INode{Type: Directory, NSQuota: -1, DSQuota: -1}
	err = walkKeys(t.Keys, &again, false, func(path, name string, id uint64, dir bool) error {
		m := KeyMeta(path, dir)
		if t.Visit != nil {
			t.Visit(path, dir, m)
		}
		n := &d
		if dir {
			again.Dirs++
		} else {
			again.Files++
			n = &f
			n.AccessTime = m.ModTime
			blocks = blocks[:0]
			for left := m.Size; left > 0; left -= min(left, keyBlockSize) {
				blocks = append(blocks, Block{ID: firstBlockID + uint64(nextBlock),
					GenStamp: firstGenSt + uint64(nextBlock), NumBytes: min(left, keyBlockSize)})
				nextBlock++
			}
			n.Blocks = blocks
		}
		n.ID, n.Name, n.ModTime, n.Perm = id, append(n.Name[:0], name...), m.ModTime, m.perm()
		return wr.INode(n)
	}, nil)
	if err != nil {
		return st, err
	}
	if again.Dirs != st.Dirs || again.Files != st.Files || nextBlock != st.Blocks {
		return st, errors.New("fsimagetest: the keys changed between WriteKeys' passes")
	}

	// The directory entries, each written when its directory closes.
	var e DirEntry
	err = walkKeys(t.Keys, &again, true, nil, func(id uint64, kids []child) error {
		e.Parent = id
		e.Children = e.Children[:0]
		for _, c := range kids {
			e.Children = append(e.Children, c.id)
		}
		return wr.Dir(&e)
	})
	if err != nil {
		return st, err
	}
	st.Summary, err = wr.Close()
	return st, err
}

func numBlocks(size uint64) int { return int((size + keyBlockSize - 1) / keyBlockSize) }

// child is a directory's child: its local name and inode ID.
type child struct {
	name string
	id   uint64
}

// frame is a directory open on the current path.
type frame struct {
	path string // ending in '/'; empty for the root
	id   uint64
	kids []child
}

// walkKeys builds the tree of keys in one pass, counting keys and skips into
// st. It calls inode, if not nil, for each inode but the root as it is
// created (parent first, in key order), with its path, local name and ID;
// and done, if not nil, for each directory with children once the keys
// have left it (the root last), its children in Hadoop's order. kids
// gathers the children for done.
func walkKeys(keys iter.Seq[string], st *KeyStats, kids bool,
	inode func(path, name string, id uint64, dir bool) error, done func(id uint64, kids []child) error) error {
	st.Keys, st.Invalid, st.UnderFile = 0, 0, 0
	stack := []frame{{id: RootID}}
	var files []string // file keys, each a prefix of the next
	next := RootID + 1
	add := func(path, name string, dir bool) error {
		top := &stack[len(stack)-1]
		if kids {
			top.kids = append(top.kids, child{name, next})
		}
		if inode != nil {
			if err := inode(path, name, next, dir); err != nil {
				return err
			}
		}
		if dir {
			stack = append(stack, frame{path: path, id: next})
		}
		next++
		return nil
	}
	pop := func() error {
		top := &stack[len(stack)-1]
		stack = stack[:len(stack)-1]
		if done == nil || len(top.kids) == 0 {
			return nil
		}
		slices.SortFunc(top.kids, func(a, b child) int { return compareSigned(a.name, b.name) })
		return done(top.id, top.kids)
	}
	var prev string
	for k := range keys {
		if st.Keys > 0 && k <= prev {
			return fmt.Errorf("fsimagetest: key %q after %q: keys must ascend", k, prev)
		}
		prev = k
		st.Keys++
		if !validKey(k) {
			st.Invalid++
			continue
		}
		for len(files) > 0 && !strings.HasPrefix(k, files[len(files)-1]) {
			files = files[:len(files)-1]
		}
		if len(files) > 0 && k[len(files[len(files)-1])] == '/' {
			st.UnderFile++
			continue
		}
		for len(stack) > 1 && !strings.HasPrefix(k, stack[len(stack)-1].path) {
			if err := pop(); err != nil {
				return err
			}
		}
		for {
			dir := stack[len(stack)-1].path
			rest := k[len(dir):]
			i := strings.IndexByte(rest, '/')
			if i < 0 {
				if rest != "" {
					files = append(files, k)
					if err := add(k, rest, false); err != nil {
						return err
					}
				}
				break
			}
			if err := add(k[:len(dir)+i+1], rest[:i], true); err != nil {
				return err
			}
		}
	}
	for len(stack) > 0 {
		if err := pop(); err != nil {
			return err
		}
	}
	return nil
}

// validKey reports whether HDFS can hold k as a path below the root.
func validKey(k string) bool {
	if k == "" || k[0] == '/' || strings.Contains(k, "//") || strings.Contains(k, ":") ||
		k == ".reserved" || strings.HasPrefix(k, ".reserved/") {
		return false
	}
	for seg := range strings.SplitSeq(k, "/") {
		if seg == "." || seg == ".." {
			return false
		}
	}
	return true
}

// compareSigned orders names as Hadoop's DFSUtilClient.compareBytes does:
// lexicographically by signed byte.
func compareSigned(a, b string) int {
	for i := range min(len(a), len(b)) {
		if a[i] != b[i] {
			return cmp.Compare(int8(a[i]), int8(b[i]))
		}
	}
	return cmp.Compare(len(a), len(b))
}

// Meta is the metadata of an inode of a key namespace.
type Meta struct {
	// Size is a file's length, zero for a directory.
	Size uint64
	// ModTime is in milliseconds since the Unix epoch; a file's access
	// time is the same.
	ModTime     int64
	User, Group string
	Mode        uint16
}

func (m Meta) perm() uint64 {
	return Perm(uint32(slices.Index(keyUsers, m.User)+1), uint32(slices.Index(keyGroups, m.Group)+1), m.Mode)
}

// The owners, groups and modes of a key namespace.
var (
	keyUsers  = []string{"hdfs", "hive", "spark", "etl"}
	keyGroups = []string{"supergroup", "hadoop", "hive", "analytics"}
	fileModes = []uint16{0o644, 0o644, 0o640, 0o600}
	dirModes  = []uint16{0o755, 0o755, 0o750, 0o775}
)

// sizeClasses is the file size distribution, small-file heavy: the per
// mille of files up to each class, and sizes from 2^lo to 2^hi drawn
// log-uniformly (each power of two equally likely, then uniform within it).
// About 1.1 blocks per file.
var sizeClasses = []struct{ permille, lo, hi uint64 }{
	{100, 0, 0},    // empty, no block
	{600, 0, 16},   // up to 64 KiB
	{850, 16, 24},  // up to 16 MiB
	{970, 24, 27},  // up to 128 MiB, one block
	{1000, 27, 32}, // up to 4 GiB, 2 to 32 blocks
}

// keyEpoch is 2025-01-01T00:00:00Z in milliseconds; modification times
// fall in the year after it.
const keyEpoch = 1735689600000

// KeyMeta is the metadata of the inode at path (a directory's ending in
// '/', the root's empty): a pure function of it. A file has one of
// sizeClasses' sizes, a time in 2025, and one of four owners, groups and
// modes; the root is hdfs:supergroup 0755.
func KeyMeta(path string, dir bool) Meta {
	if path == "" {
		return Meta{ModTime: keyEpoch, User: keyUsers[0], Group: keyGroups[0], Mode: 0o755}
	}
	h := fnv.New64a()
	h.Write([]byte(path))
	x := mix(h.Sum64())
	y := mix(x)
	m := Meta{
		ModTime: keyEpoch + int64(x%(365*86400000)),
		User:    keyUsers[y&3],
		Group:   keyGroups[y>>2&3],
	}
	if dir {
		m.Mode = dirModes[y>>4&3]
		return m
	}
	m.Mode = fileModes[y>>4&3]
	p := y >> 8 % 1000
	for _, c := range sizeClasses {
		if p < c.permille {
			if c.hi > c.lo {
				e := c.lo + y>>20%(c.hi-c.lo)
				m.Size = 1<<e + y>>32%(1<<e)
			}
			break
		}
	}
	return m
}

// mix is the SplitMix64 finalizer.
func mix(x uint64) uint64 {
	x ^= x >> 30
	x *= 0xbf58476d1ce4e5b9
	x ^= x >> 27
	x *= 0x94d049bb133111eb
	return x ^ x>>31
}
