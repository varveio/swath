// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimagetest

import (
	"errors"
	"io"
	"strconv"
)

// Synthetic describes a generated namespace, computed arithmetically and
// streamed so that its size costs no memory: directories numbered
// breadth-first, directory d holding subdirectories FanOut*d+1 to
// FanOut*d+FanOut and up to Width files. Inode k (directories first, then
// files) has ID RootID + k*IDStride. Names are a 'd' or 'f' and the index,
// zero-padded to NameLen bytes, so each DirEntry lists its children in
// Hadoop's name order.
type Synthetic struct {
	Options
	// INodes is the total, root included (at least 1).
	INodes int
	// FanOut is the number of subdirectories per directory (at least 1).
	FanOut int
	// Width is the number of files per directory.
	Width int
	// NameLen pads names; zero or too short uses the shortest that fits.
	NameLen int
	// IDStride spaces inode IDs; zero means 1 (dense).
	IDStride uint64
	// BlockBytes, if positive, gives every file one block of this size.
	BlockBytes uint64
}

// SyntheticStats describes what WriteSynthetic wrote.
type SyntheticStats struct {
	Dirs, Files int
	// Edges counts DirEntry children; every non-root inode is one.
	Edges int
	// Length sums the files' block bytes.
	Length uint64
	// LastID is the largest inode ID.
	LastID  uint64
	Summary Summary
}

func (s *Synthetic) layout() (dirs, files int, err error) {
	if s.INodes < 1 || s.FanOut < 1 || s.Width < 0 {
		return 0, 0, errors.New("fsimagetest: Synthetic needs INodes >= 1, FanOut >= 1, Width >= 0")
	}
	dirs = (s.INodes + s.Width) / (s.Width + 1) // ceil(INodes / (Width+1))
	return dirs, s.INodes - dirs, nil
}

// ID returns the inode ID of index k.
func (s *Synthetic) ID(k int) uint64 { return RootID + uint64(k)*max(s.IDStride, 1) }

// WriteSynthetic streams the namespace to w.
func WriteSynthetic(w io.Writer, s Synthetic) (SyntheticStats, error) {
	var st SyntheticStats
	dirs, files, err := s.layout()
	if err != nil {
		return st, err
	}
	digits := len(strconv.Itoa(max(dirs, files)))
	nameLen := max(s.NameLen, 1+digits)
	name := func(dst []byte, kind byte, i int) []byte {
		dst = append(dst[:0], kind)
		num := strconv.AppendInt(nil, int64(i), 10)
		for range nameLen - 1 - len(num) {
			dst = append(dst, '0')
		}
		return append(dst, num...)
	}
	total := dirs + files
	st.Dirs, st.Files, st.LastID = dirs, files, s.ID(total-1)
	wr, err := NewWriter(w, s.Options)
	if err != nil {
		return st, err
	}
	if err := wr.INodeHeader(st.LastID, uint64(total)); err != nil {
		return st, err
	}
	const t0 = 1700000000000
	perm := Perm(1, 1, 0o755)
	n := INode{Type: Directory, Perm: perm, NSQuota: -1, DSQuota: -1}
	for d := range dirs {
		n.ID, n.ModTime = s.ID(d), t0+int64(d)
		n.Name = n.Name[:0]
		if d > 0 {
			n.Name = name(n.Name, 'd', d)
		}
		if err := wr.INode(&n); err != nil {
			return st, err
		}
	}
	f := INode{Type: File, Perm: Perm(1, 1, 0o644), Replication: 3, PreferredBlockSize: 128 << 20}
	var blk [1]Block
	for j := range files {
		k := dirs + j
		f.ID, f.ModTime, f.AccessTime = s.ID(k), t0+int64(k), t0+int64(k)
		f.Name = name(f.Name, 'f', j)
		f.Blocks = nil
		if s.BlockBytes > 0 {
			blk[0] = Block{ID: 1<<30 + uint64(j), GenStamp: 1001, NumBytes: s.BlockBytes}
			f.Blocks = blk[:]
			st.Length += s.BlockBytes
		}
		if err := wr.INode(&f); err != nil {
			return st, err
		}
	}
	var e DirEntry
	for d := range dirs {
		e.Parent = s.ID(d)
		e.Children = e.Children[:0]
		for c := s.FanOut*d + 1; c <= s.FanOut*d+s.FanOut && c < dirs; c++ {
			e.Children = append(e.Children, s.ID(c))
		}
		for j := d * s.Width; j < (d+1)*s.Width && j < files; j++ {
			e.Children = append(e.Children, s.ID(dirs+j))
		}
		if len(e.Children) == 0 {
			continue
		}
		st.Edges += len(e.Children)
		if err := wr.Dir(&e); err != nil {
			return st, err
		}
	}
	st.Summary, err = wr.Close()
	return st, err
}
