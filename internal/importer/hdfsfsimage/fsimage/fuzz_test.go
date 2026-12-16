// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage_test

import (
	"bytes"
	"context"
	"errors"
	"math"
	"os"
	"path/filepath"
	"reflect"
	"slices"
	"testing"

	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage/fsimagetest"
)

// fuzzLimits keeps one fuzz input's worst case small.
var fuzzLimits = fsimage.Limits{SummaryBytes: 1 << 16, Sections: 256, RecordBytes: 1 << 20, StringTableBytes: 1 << 20}

func FuzzOpen(f *testing.F) {
	for _, o := range []fsimagetest.Options{{}, {Codec: fsimagetest.Zlib}, {Codec: fsimagetest.Gzip}, {SubSection: 3}, {LayoutVersion: -63}} {
		b, _ := fsimagetest.Sample(o).MustBuild()
		f.Add(b)
	}
	b, _ := synthetic(f, fsimagetest.Synthetic{INodes: 40, FanOut: 2, Width: 3, Options: fsimagetest.Options{SubSection: 7}})
	f.Add(b)
	paths, _ := filepath.Glob(filepath.Join("testdata", "*.img"))
	for _, p := range paths {
		b, err := os.ReadFile(p)
		if err != nil {
			f.Fatal(err)
		}
		f.Add(b)
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		im, err := fsimage.OpenLimits(bytes.NewReader(data), int64(len(data)), fuzzLimits)
		if err != nil {
			checkClass(t, err)
			return
		}
		ctx := context.Background()
		_, err = im.NameSystem()
		checkClass(t, err)
		_, err = im.Strings(context.Background())
		checkClass(t, err)
		h, herr := im.INodeHeader()
		num := h.Count
		checkClass(t, herr)
		var n uint64
		err = im.INodes(ctx, func(x *fsimage.INode) error {
			if x.Type < fsimage.TypeFile || x.Type > fsimage.TypeSymlink || x.Length < 0 {
				t.Fatalf("decoded an invalid inode %+v", x)
			}
			n++
			return nil
		})
		checkClass(t, err)
		if err == nil && n != num {
			t.Fatalf("INodes accepted %d inodes against a header of %d", n, num)
		}
		checkClass(t, im.Directories(ctx, math.MaxInt, math.MaxInt, func(*fsimage.DirEntry) error { return nil }))
		checkClass(t, im.References(ctx, func(uint32, *fsimage.Reference) error { return nil }))
		checkClass(t, im.Frames(ctx, fsimage.SectionINode, 512, func(fr *fsimage.Frames) error {
			var x fsimage.INode
			for i := range fr.Len() {
				checkClass(t, fsimage.DecodeINode(fr.Record(i), &x))
			}
			return nil
		}))
	})
}

// checkClass fails on an error outside the package's classes.
func checkClass(t *testing.T, err error) {
	t.Helper()
	if err != nil && !errors.Is(err, fsimage.ErrFormat) && !errors.Is(err, fsimage.ErrUnsupported) && !errors.Is(err, fsimage.ErrLimit) {
		t.Fatalf("unclassified error: %v", err)
	}
}

func FuzzDecodeINode(f *testing.F) {
	for _, n := range fsimagetest.Sample(fsimagetest.Options{}).INodes {
		f.Add(fsimagetest.AppendINode(nil, &n))
	}
	f.Add([]byte{0x08, 0x01, 0x10, 0x01, 0x22, 0x00})
	f.Fuzz(func(t *testing.T, data []byte) {
		var n fsimage.INode
		err := fsimage.DecodeINode(data, &n)
		if err != nil {
			checkClass(t, err)
			return
		}
		if n.Type < fsimage.TypeFile || n.Type > fsimage.TypeSymlink || n.Length < 0 || n.Blocks < 0 {
			t.Fatalf("decoded an invalid inode %+v", n)
		}
		// Names and targets are views of the record.
		for _, v := range [][]byte{n.Name, n.Target} {
			if len(v) > 0 && !within(data, v) {
				t.Fatal("a view escapes the record")
			}
		}
		// Decoding is a function of the bytes alone.
		var again fsimage.INode
		if err := fsimage.DecodeINode(slices.Clone(data), &again); err != nil || !sameINode(&n, &again) {
			t.Fatalf("second decode differs: %v", err)
		}
	})
}

// within reports whether inner is a subslice of outer.
func within(outer, inner []byte) bool {
	for i := range len(outer) - len(inner) + 1 {
		if &outer[i] == &inner[0] {
			return true
		}
	}
	return false
}

func sameINode(a, b *fsimage.INode) bool {
	x, y := *a, *b
	if !bytes.Equal(x.Name, y.Name) || !bytes.Equal(x.Target, y.Target) {
		return false
	}
	x.Name, x.Target, y.Name, y.Target = nil, nil, nil, nil
	return reflect.DeepEqual(x, y)
}

// FuzzDirEntry decodes a record within bounds of up to maxChildren
// children and maxRefs reference children: a record the unbounded decoder
// refuses is refused, and one it accepts is accepted alike within bounds
// its counts meet, else refused as past one (ErrLimit).
func FuzzDirEntry(f *testing.F) {
	for _, e := range fsimagetest.Sample(fsimagetest.Options{}).Dirs {
		for _, unpacked := range []bool{false, true} {
			e.Unpacked = unpacked
			b := fsimagetest.AppendDirEntry(nil, &e)
			f.Add(b, uint16(len(e.Children)), uint16(len(e.RefChildren)))
			f.Add(b, uint16(max(len(e.Children)-1, 0)), uint16(len(e.RefChildren)))
		}
	}
	f.Add([]byte{0x08, 0x01, 0x12, 0x02, 0x80, 0x01, 0x18, 0x05}, uint16(1), uint16(0))
	f.Fuzz(func(t *testing.T, data []byte, maxChildren, maxRefs uint16) {
		var e fsimage.DirEntry
		if err := fsimage.DecodeDirEntry(data, &e, math.MaxInt, math.MaxInt); err != nil {
			checkClass(t, err)
			if fsimage.DecodeDirEntry(data, &fsimage.DirEntry{}, int(maxChildren), int(maxRefs)) == nil {
				t.Fatalf("accepted within bounds what is refused without: %v", err)
			}
			return
		}
		if len(e.Children)+len(e.RefChildren) > len(data) {
			t.Fatalf("%d values from %d bytes", len(e.Children)+len(e.RefChildren), len(data))
		}
		var bounded fsimage.DirEntry
		err := fsimage.DecodeDirEntry(data, &bounded, int(maxChildren), int(maxRefs))
		switch within := len(e.Children) <= int(maxChildren) && len(e.RefChildren) <= int(maxRefs); {
		case within && err != nil:
			t.Fatalf("%d and %d values within bounds %d and %d: %v", len(e.Children), len(e.RefChildren), maxChildren, maxRefs, err)
		case !within && !errors.Is(err, fsimage.ErrLimit):
			t.Fatalf("%d and %d values past bounds %d and %d: %v", len(e.Children), len(e.RefChildren), maxChildren, maxRefs, err)
		case within && (bounded.Parent != e.Parent || !slices.Equal(bounded.Children, e.Children) || !slices.Equal(bounded.RefChildren, e.RefChildren)):
			t.Fatal("the bounded decoding differs")
		}
		// Re-encoding packed and unpacked decodes to the same entry.
		for _, unpacked := range []bool{false, true} {
			b := fsimagetest.AppendDirEntry(nil, &fsimagetest.DirEntry{Parent: e.Parent, Children: e.Children, RefChildren: e.RefChildren, Unpacked: unpacked})
			var again fsimage.DirEntry
			if err := fsimage.DecodeDirEntry(b, &again, len(e.Children), len(e.RefChildren)); err != nil {
				t.Fatal(err)
			}
			if again.Parent != e.Parent || !slices.Equal(again.Children, e.Children) || !slices.Equal(again.RefChildren, e.RefChildren) {
				t.Fatalf("round trip (unpacked=%t) differs", unpacked)
			}
		}
	})
}

// FuzzSectionPayload keeps the container valid and fuzzes what one section
// holds: data replaces the stored bytes of INODE, INODE_DIR, INODE_REFERENCE
// or STRING_TABLE (chosen by its first byte) in an uncompressed or a zlib
// image, reaching the framing, inflation and record decoders that FuzzOpen's
// mutations of the summary seldom get past.
func FuzzSectionPayload(f *testing.F) {
	names := []string{"INODE", "INODE_DIR", "INODE_REFERENCE", "STRING_TABLE"}
	for _, o := range []fsimagetest.Options{{}, {Codec: fsimagetest.Zlib}} {
		b, sum := fsimagetest.Sample(o).MustBuild()
		for i, name := range names {
			s := sum.Find(name)
			sel := byte(i)
			if o.Codec == fsimagetest.Zlib {
				sel |= 0x80
			}
			f.Add(append([]byte{sel}, b[s.Offset:s.Offset+s.Length]...))
		}
	}
	type built struct {
		b   []byte
		sum fsimagetest.Summary
	}
	images := map[bool]built{}
	for _, zlib := range []bool{false, true} {
		o := fsimagetest.Options{}
		if zlib {
			o.Codec = fsimagetest.Zlib
		}
		b, sum := fsimagetest.Sample(o).MustBuild()
		images[zlib] = built{b, sum}
	}
	f.Fuzz(func(t *testing.T, data []byte) {
		if len(data) == 0 {
			return
		}
		name := names[int(data[0]&0x7f)%len(names)]
		img := images[data[0]&0x80 != 0]
		b := rewriteBytes(img.b, img.sum, name, func([]byte) []byte { return data[1:] })
		im, err := fsimage.OpenLimits(bytes.NewReader(b), int64(len(b)), fuzzLimits)
		if err != nil {
			t.Fatalf("the container broke: %v", err)
		}
		ctx := context.Background()
		checkClass(t, im.INodes(ctx, func(*fsimage.INode) error { return nil }))
		checkClass(t, im.Directories(ctx, math.MaxInt, math.MaxInt, func(*fsimage.DirEntry) error { return nil }))
		checkClass(t, im.References(ctx, func(uint32, *fsimage.Reference) error { return nil }))
		_, err = im.Strings(context.Background())
		checkClass(t, err)
		if name == fsimage.SectionINode || name == fsimage.SectionINodeDir {
			checkClass(t, im.Frames(ctx, name, 64, func(*fsimage.Frames) error { return nil }))
		}
	})
}
