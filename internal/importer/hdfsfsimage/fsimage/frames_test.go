// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage_test

import (
	"bytes"
	"context"
	"fmt"
	"math"
	"slices"
	"strings"
	"sync"
	"testing"

	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage/fsimagetest"
)

func synthetic(t testing.TB, s fsimagetest.Synthetic) ([]byte, fsimagetest.SyntheticStats) {
	t.Helper()
	var b bytes.Buffer
	st, err := fsimagetest.WriteSynthetic(&b, s)
	if err != nil {
		t.Fatal(err)
	}
	return b.Bytes(), st
}

// TestSubsectionsIgnored: sub-section entries, which index a section for
// Hadoop's parallel loader, need not tile it: the decoder reads every
// section whole. Here they are written into a compressed image, where
// Hadoop never writes them.
func TestSubsectionsIgnored(t *testing.T) {
	_, sum := fsimagetest.Sample(fsimagetest.Options{Codec: fsimagetest.Zlib}).MustBuild()
	inode := sum.Find("INODE")
	b := withSummary(t, fsimagetest.Options{Codec: fsimagetest.Zlib}, func(s *fsimagetest.Summary) {
		s.Sections = append(s.Sections, fsimagetest.Section{Name: "INODE_SUB", Offset: inode.Offset + 10, Length: 3})
	})
	must(t, drain(mustOpen(t, b)))
}

// TestFrames frames INODE and INODE_DIR into byte-budgeted batches, decodes
// them on workers and checks every record arrives exactly once.
func TestFrames(t *testing.T) {
	for _, o := range []fsimagetest.Options{{}, {Codec: fsimagetest.Zlib}, {SubSection: 2000}} {
		t.Run(o.Codec.String()+fmt.Sprint(o.SubSection), func(t *testing.T) {
			spec := fsimagetest.Synthetic{INodes: 9000, FanOut: 3, Width: 30, IDStride: 2, Options: o}
			b, _ := synthetic(t, spec)
			im := mustOpen(t, b)
			ctx := context.Background()
			var serial []uint64
			must(t, im.INodes(ctx, func(n *fsimage.INode) error { serial = append(serial, n.ID); return nil }))
			const budget = 4096
			got := make([]uint64, len(serial))
			var mu sync.Mutex
			var wg sync.WaitGroup
			var firstErr error
			batches := 0
			var count uint64
			small := 0
			must(t, im.Frames(ctx, fsimage.SectionINode, budget, func(f *fsimage.Frames) error {
				batches++
				if f.First != count || f.Len() == 0 {
					t.Errorf("batch at %d after %d records holds %d", f.First, count, f.Len())
				}
				size := 0
				for i := range f.Len() {
					size += len(f.Record(i))
				}
				// A batch counts 8 bytes a record for its offset and is
				// passed on at the record that reaches budget.
				if cost := size + 8*f.Len(); cost-len(f.Record(f.Len()-1))-8 >= budget {
					t.Errorf("batch at %d overshoots its budget: %d bytes", f.First, cost)
				}
				if small > 0 {
					t.Errorf("a batch of %d bytes, under budget, was not the last", small)
				}
				if size+8*f.Len() < budget {
					small = size
				}
				count += uint64(f.Len())
				at := f.First
				wg.Go(func() {
					var n fsimage.INode
					for i := range f.Len() {
						if err := fsimage.DecodeINode(f.Record(i), &n); err != nil {
							mu.Lock()
							firstErr = err
							mu.Unlock()
							return
						}
						got[at+uint64(i)] = n.ID
					}
				})
				return nil
			}))
			wg.Wait()
			must(t, firstErr)
			if !slices.Equal(got, serial) || batches < 10 {
				t.Errorf("framed decode differs from serial (%d batches)", batches)
			}
			// Directory frames.
			var edges int
			var e fsimage.DirEntry
			must(t, im.Frames(ctx, fsimage.SectionINodeDir, budget, func(f *fsimage.Frames) error {
				for i := range f.Len() {
					must(t, fsimage.DecodeDirEntry(f.Record(i), &e, math.MaxInt, math.MaxInt))
					edges += len(e.Children)
				}
				return nil
			}))
			if edges != spec.INodes-1 {
				t.Errorf("framed directories hold %d edges", edges)
			}
		})
	}
	b, _ := fsimagetest.Sample(fsimagetest.Options{}).MustBuild()
	im := mustOpen(t, b)
	if err := im.Frames(context.Background(), fsimage.SectionINode, 0, func(*fsimage.Frames) error { return nil }); err == nil {
		t.Error("framed with no budget")
	}
}

func TestSynthetic(t *testing.T) {
	spec := fsimagetest.Synthetic{INodes: 1001, FanOut: 2, Width: 9, IDStride: 1000, NameLen: 20, BlockBytes: 5}
	b, st := synthetic(t, spec)
	im := mustOpen(t, b)
	if st.Dirs != 101 || st.Files != 900 || st.Edges != 1000 || st.Length != 4500 || st.LastID != fsimage.RootID+1000*1000 {
		t.Errorf("stats %+v", st)
	}
	h, err := im.INodeHeader()
	must(t, err)
	if h != (fsimage.INodeHeader{LastID: st.LastID, Count: 1001}) {
		t.Errorf("header %+v", h)
	}
	var length int64
	types := map[fsimage.Type]int{}
	must(t, im.INodes(context.Background(), func(n *fsimage.INode) error {
		length += n.Length
		types[n.Type]++
		if n.ID != fsimage.RootID && len(n.Name) != 20 {
			t.Fatalf("name %q", n.Name)
		}
		return nil
	}))
	if length != 4500 || types[fsimage.TypeFile] != 900 || types[fsimage.TypeDirectory] != 101 {
		t.Errorf("length %d, inodes %v", length, types)
	}
}

// TestFramesCountRecordOffsets: a batch's budget counts each record's
// offset, so a run of empty records cannot grow one batch without bound.
func TestFramesCountRecordOffsets(t *testing.T) {
	img := fsimagetest.Sample(fsimagetest.Options{Codec: fsimagetest.Zlib})
	b := rewrite(t, img, "INODE_DIR", func([]byte) []byte { return zlibSection(make([]byte, 100000)) })
	im := mustOpen(t, b)
	const budget = 4096
	n := 0
	must(t, im.Frames(context.Background(), fsimage.SectionINodeDir, budget, func(f *fsimage.Frames) error {
		if f.Len() > budget/8 {
			t.Fatalf("a batch of %d empty records", f.Len())
		}
		n += f.Len()
		return nil
	}))
	if n != 100000 {
		t.Errorf("framed %d records", n)
	}
}

// TestFramesRefusesOtherSections: only INODE and INODE_DIR frame.
func TestFramesRefusesOtherSections(t *testing.T) {
	b, _ := fsimagetest.Sample(fsimagetest.Options{}).MustBuild()
	im := mustOpen(t, b)
	for _, name := range []string{fsimage.SectionINodeReference, fsimage.SectionStringTable, fsimage.SectionINodeSub} {
		if err := im.Frames(context.Background(), name, 4096, func(*fsimage.Frames) error { return nil }); err == nil || !strings.Contains(err.Error(), "cannot frame") {
			t.Errorf("%s: %v", name, err)
		}
	}
}
