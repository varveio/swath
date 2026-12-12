// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

// Command hdfsimage writes a Hadoop fsimage of a key namespace
// (fsimagetest.WriteKeys) from one bucket shape's keys (package
// internal/shapes) at a scale, from fsimagetest.Warehouse (-shape
// warehouse), or from a key file (-keys: one key per line in byte order,
// bench/shapekeys' format), and prints what it wrote as one JSON object.
//
// With -oracle it also writes the listing the image must decode to, so that
// a reader can be checked without Hadoop: one line per inode but the root,
// in byte order of path,
//
//	KIND TAB SIZE TAB PATH
//
// KIND is d or f, SIZE a file's length in bytes (0 for a directory), and
// PATH relative to the root, without a leading '/', a directory's ending in
// '/'. The rest of an inode's metadata is fsimagetest.KeyMeta of its path.
//
// With -decode it writes nothing: it decodes an image (any Hadoop fsimage)
// with package fsimage, serially and, where the image has INODE_SUB
// windows, one goroutine per window, and prints the section table, the
// counts and the times.
//
//	go run ./bench/hdfsimage -shape warehouse -scale 10000000 -out wh.fsimage -oracle wh.oracle
//	go run ./bench/hdfsimage -keys bucket.keys -codec zlib -out bucket.fsimage
//	go run ./bench/hdfsimage -decode fsimage_0000000000000000002
package main

import (
	"bufio"
	"context"
	"encoding/json"
	"flag"
	"fmt"
	"iter"
	"log"
	"os"
	"slices"
	"sync"
	"time"

	"github.com/varveio/swath/internal/shapes"
	"github.com/varveio/swath/internal/importer/hdfs/fsimage"
	"github.com/varveio/swath/internal/importer/hdfs/fsimage/fsimagetest"
	"github.com/varveio/swath/internal/source/scalefake"
)

func main() {
	shape := flag.String("shape", "", "the shape's name (internal/shapes, or warehouse)")
	scale := flag.Int("scale", 10_000, "the shape's scale (about this many keys)")
	keyFile := flag.String("keys", "", "the key file to read instead of a shape")
	out := flag.String("out", "", "the image to write")
	oracle := flag.String("oracle", "", "the listing to write")
	codec := flag.String("codec", "none", "the section compression: none, zlib or gzip")
	sub := flag.Int("subsections", 0, "inodes per INODE_SUB sub-section (0: none)")
	decodeFile := flag.String("decode", "", "the image to decode instead")
	flag.Parse()
	if *decodeFile != "" {
		report(decode(*decodeFile))
		return
	}
	keys, err := source(*shape, *scale, *keyFile)
	if err != nil || *out == "" {
		log.Fatalf("hdfsimage: -out and one of -shape and -keys are required (%v)", err)
	}
	o := fsimagetest.Options{SubSection: *sub}
	if o.Codec, err = parseCodec(*codec); err != nil {
		log.Fatal(err)
	}
	report(write(keys, o, *out, *oracle))
}

// source is the key sequence the flags name.
func source(shape string, scale int, keyFile string) (iter.Seq[string], error) {
	switch {
	case keyFile != "" && shape != "":
		return nil, fmt.Errorf("-shape and -keys are exclusive")
	case keyFile != "":
		f, err := os.Open(keyFile)
		if err != nil {
			return nil, err
		}
		defer f.Close()
		ks, err := scalefake.ReadKeys(bufio.NewReader(f))
		if err != nil {
			return nil, fmt.Errorf("%s: %w", keyFile, err)
		}
		return func(yield func(string) bool) {
			for i := range ks.Len() {
				if !yield(ks.Key(i)) {
					return
				}
			}
		}, nil
	case shape == "warehouse":
		return fsimagetest.Warehouse(scale), nil
	}
	s, ok := shapes.Lookup(shape)
	if !ok {
		return nil, fmt.Errorf("no shape %q", shape)
	}
	return slices.Values(s.Keys(scale)), nil
}

func parseCodec(name string) (fsimagetest.Codec, error) {
	for _, c := range []fsimagetest.Codec{fsimagetest.None, fsimagetest.Zlib, fsimagetest.Gzip} {
		if c.String() == name {
			return c, nil
		}
	}
	return 0, fmt.Errorf("hdfsimage: unknown codec %q", name)
}

// written is what write prints.
type written struct {
	Keys      int     `json:"keys"`
	Invalid   int     `json:"invalid"`
	UnderFile int     `json:"under_file"`
	INodes    int     `json:"inodes"`
	Dirs      int     `json:"dirs"`
	Files     int     `json:"files"`
	Blocks    int     `json:"blocks"`
	Length    uint64  `json:"length"`
	Bytes     int64   `json:"bytes"`
	Seconds   float64 `json:"seconds"`
}

func write(keys iter.Seq[string], o fsimagetest.Options, out, oracle string) (written, error) {
	t := fsimagetest.KeyTree{Options: o, Keys: keys}
	var ow *bufio.Writer
	if oracle != "" {
		f, err := os.Create(oracle)
		if err != nil {
			return written{}, err
		}
		defer f.Close()
		ow = bufio.NewWriterSize(f, 1<<20)
		t.Visit = func(path string, dir bool, m fsimagetest.Meta) {
			kind := 'f'
			if dir {
				kind = 'd'
			}
			fmt.Fprintf(ow, "%c\t%d\t%s\n", kind, m.Size, path)
		}
	}
	f, err := os.Create(out)
	if err != nil {
		return written{}, err
	}
	defer f.Close()
	start := time.Now()
	st, err := fsimagetest.WriteKeys(f, t)
	if err != nil {
		return written{}, err
	}
	if err := f.Close(); err != nil {
		return written{}, err
	}
	if ow != nil {
		if err := ow.Flush(); err != nil {
			return written{}, err
		}
	}
	fi, err := os.Stat(out)
	if err != nil {
		return written{}, err
	}
	return written{Keys: st.Keys, Invalid: st.Invalid, UnderFile: st.UnderFile, INodes: st.INodes(),
		Dirs: st.Dirs, Files: st.Files, Blocks: st.Blocks, Length: st.Length, Bytes: fi.Size(),
		Seconds: time.Since(start).Seconds()}, nil
}

// decoded is what decode prints. Dirs excludes the root.
type decoded struct {
	Codec       string    `json:"codec"`
	Sections    []section `json:"sections"`
	INodeSub    int       `json:"inode_sub"`
	INodeDirSub int       `json:"inode_dir_sub"`
	INodes      int       `json:"inodes"`
	Dirs        int       `json:"dirs"`
	Files       int       `json:"files"`
	Blocks      int       `json:"blocks"`
	Length      int64     `json:"length"`
	Children    int       `json:"children"`
	Serial      float64   `json:"inodes_serial_s"`
	Windows     float64   `json:"inodes_windows_s,omitempty"`
	DirSerial   float64   `json:"dirs_serial_s"`
}

// section is one FileSummary entry.
type section struct {
	Name   string `json:"name"`
	Offset int64  `json:"offset"`
	Length int64  `json:"length"`
}

// counts tallies inodes.
type counts struct {
	inodes, dirs, files, blocks int
	length                      int64
}

func (c *counts) add(n *fsimage.INode) error {
	c.inodes++
	switch n.Type {
	case fsimage.TypeDirectory:
		c.dirs++
	case fsimage.TypeFile:
		c.files++
		c.blocks += n.Blocks
		c.length += n.Length
	}
	return nil
}

func decode(path string) (decoded, error) {
	f, err := os.Open(path)
	if err != nil {
		return decoded{}, err
	}
	defer f.Close()
	fi, err := f.Stat()
	if err != nil {
		return decoded{}, err
	}
	im, err := fsimage.Open(f, fi.Size())
	if err != nil {
		return decoded{}, err
	}
	ctx := context.Background()
	sum := im.Summary()
	d := decoded{Codec: sum.Codec}
	for _, s := range sum.Sections {
		d.Sections = append(d.Sections, section{s.Name, s.Offset, s.Length})
		switch s.Name {
		case fsimage.SectionINodeSub:
			d.INodeSub++
		case fsimage.SectionINodeDirSub:
			d.INodeDirSub++
		}
	}
	start := time.Now()
	var c counts
	if err := im.INodes(ctx, c.add); err != nil {
		return d, err
	}
	d.Serial = time.Since(start).Seconds()
	d.INodes, d.Dirs, d.Files, d.Blocks, d.Length = c.inodes, c.dirs-1, c.files, c.blocks, c.length
	if subs := im.INodeSubsections(); len(subs) > 0 {
		start = time.Now()
		per := make([]counts, len(subs))
		errs := make([]error, len(subs))
		var wg sync.WaitGroup
		for i, s := range subs {
			wg.Go(func() { errs[i] = im.INodesIn(ctx, s, per[i].add) })
		}
		wg.Wait()
		d.Windows = time.Since(start).Seconds()
		total := 0
		for i := range per {
			if errs[i] != nil {
				return d, errs[i]
			}
			total += per[i].inodes
		}
		if total != c.inodes {
			return d, fmt.Errorf("the windows hold %d inodes, the section %d", total, c.inodes)
		}
	}
	start = time.Now()
	err = im.Directories(ctx, func(e *fsimage.DirEntry) error {
		d.Children += len(e.Children) + len(e.RefChildren)
		return nil
	})
	d.DirSerial = time.Since(start).Seconds()
	return d, err
}

func report(v any, err error) {
	if err != nil {
		log.Fatalf("hdfsimage: %v", err)
	}
	b, err := json.Marshal(v)
	if err != nil {
		log.Fatal(err)
	}
	fmt.Println(string(b))
}
