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
//	go run ./bench/hdfsimage -shape warehouse -scale 10000000 -out wh.fsimage -oracle wh.oracle
//	go run ./bench/hdfsimage -keys bucket.keys -codec zlib -out bucket.fsimage
package main

import (
	"bufio"
	"encoding/json"
	"flag"
	"fmt"
	"iter"
	"log"
	"os"
	"slices"
	"time"

	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage/fsimagetest"
	"github.com/varveio/swath/internal/shapes"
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
	flag.Parse()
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
