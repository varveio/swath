// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage_test

import (
	"bytes"
	"context"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strconv"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/importer/hdfs/fsimage"
	"github.com/varveio/swath/internal/importer/hdfs/fsimage/fsimagetest"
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

type idName struct {
	id   uint64
	name string
}

// TestSubsectionWindows decodes each INODE_SUB and INODE_DIR_SUB window on
// its own goroutine and checks that together they hold exactly the serial
// decode's records, in order, with the INodeSection header consumed once.
func TestSubsectionWindows(t *testing.T) {
	spec := fsimagetest.Synthetic{INodes: 20000, FanOut: 4, Width: 50, IDStride: 3, NameLen: 9,
		Options: fsimagetest.Options{SubSection: 1500}}
	b, st := synthetic(t, spec)
	im := mustOpen(t, b)
	ctx := context.Background()
	inodeSubs, dirSubs := im.INodeSubsections(), im.DirSubsections()
	if len(inodeSubs) != 14 || len(dirSubs) < 10 {
		t.Fatalf("%d INODE_SUB and %d INODE_DIR_SUB windows", len(inodeSubs), len(dirSubs))
	}
	inodeSec, _ := im.Section(fsimage.SectionINode)
	if inodeSubs[0].Offset != inodeSec.Offset {
		t.Fatalf("the first window starts at %d, the section at %d", inodeSubs[0].Offset, inodeSec.Offset)
	}
	var serial []idName
	must(t, im.INodes(ctx, func(n *fsimage.INode) error {
		serial = append(serial, idName{n.ID, string(n.Name)})
		return nil
	}))
	if len(serial) != spec.INodes {
		t.Fatalf("serial decode found %d inodes", len(serial))
	}
	parts := make([][]idName, len(inodeSubs))
	var wg sync.WaitGroup
	errs := make([]error, len(inodeSubs))
	for i, w := range inodeSubs {
		wg.Go(func() {
			errs[i] = im.INodesIn(ctx, w, func(n *fsimage.INode) error {
				parts[i] = append(parts[i], idName{n.ID, string(n.Name)})
				return nil
			})
		})
	}
	wg.Wait()
	for i, err := range errs {
		if err != nil {
			t.Fatalf("window %d: %v", i, err)
		}
		if len(parts[i]) != 1500 && i < len(parts)-1 {
			t.Errorf("window %d holds %d inodes", i, len(parts[i]))
		}
	}
	if joined := slices.Concat(parts...); !slices.Equal(joined, serial) {
		t.Errorf("windows hold %d inodes, not the serial %d in order", len(joined), len(serial))
	}

	var serialDirs []string
	must(t, im.Directories(ctx, func(e *fsimage.DirEntry) error {
		serialDirs = append(serialDirs, fmtDir(e))
		return nil
	}))
	dirParts := make([][]string, len(dirSubs))
	for i, w := range dirSubs {
		wg.Go(func() {
			errs[i] = im.DirectoriesIn(ctx, w, func(e *fsimage.DirEntry) error {
				dirParts[i] = append(dirParts[i], fmtDir(e))
				return nil
			})
		})
	}
	wg.Wait()
	edges := 0
	must(t, im.Directories(ctx, func(e *fsimage.DirEntry) error { edges += len(e.Children); return nil }))
	if joined := slices.Concat(dirParts...); !slices.Equal(joined, serialDirs) || edges != st.Edges || edges != spec.INodes-1 {
		t.Errorf("dir windows hold %d entries (serial %d), %d edges (written %d)", len(joined), len(serialDirs), edges, st.Edges)
	}

	// A window must be one the image declares: never an arbitrary range.
	for _, w := range []fsimage.Section{
		{Name: fsimage.SectionINodeSub, Offset: inodeSubs[1].Offset + 1, Length: inodeSubs[1].Length - 1},
		{Name: fsimage.SectionINodeSub, Offset: inodeSubs[0].Offset, Length: inodeSubs[0].Length + inodeSubs[1].Length},
		dirSubs[0],
	} {
		if err := im.INodesIn(ctx, w, func(*fsimage.INode) error { return nil }); err == nil {
			t.Errorf("INodesIn accepted %+v", w)
		}
	}
	if err := im.DirectoriesIn(ctx, inodeSubs[2], func(*fsimage.DirEntry) error { return nil }); err == nil {
		t.Error("DirectoriesIn accepted an INODE_SUB window")
	}
	// The parent section is itself a window.
	n := 0
	must(t, im.INodesIn(ctx, inodeSec, func(*fsimage.INode) error { n++; return nil }))
	if n != spec.INodes {
		t.Errorf("the INODE window holds %d inodes", n)
	}
}

// TestSubsectionsOfCompressedImage: a compressed section is one codec
// stream, so sub-section entries in it (which Hadoop never writes) are
// validated but not offered as windows.
func TestSubsectionsOfCompressedImage(t *testing.T) {
	_, sum := fsimagetest.Sample(fsimagetest.Options{Codec: fsimagetest.Zlib}).MustBuild()
	inode := sum.Find("INODE")
	b := withSummary(t, fsimagetest.Options{Codec: fsimagetest.Zlib}, func(s *fsimagetest.Summary) {
		s.Sections = append(s.Sections,
			fsimagetest.Section{Name: "INODE_SUB", Offset: inode.Offset, Length: 10},
			fsimagetest.Section{Name: "INODE_SUB", Offset: inode.Offset + 10, Length: inode.Length - 10})
	})
	im := mustOpen(t, b)
	if subs := im.INodeSubsections(); subs != nil {
		t.Fatalf("compressed image offers windows %v", subs)
	}
	w := fsimage.Section{Name: "INODE_SUB", Offset: int64(inode.Offset) + 10, Length: int64(inode.Length) - 10}
	if err := im.INodesIn(context.Background(), w, func(*fsimage.INode) error { return nil }); err == nil {
		t.Error("INodesIn decoded a window inside a zlib stream")
	}
	must(t, drain(im))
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
			windows := []fsimage.Section{}
			if subs := im.INodeSubsections(); len(subs) > 0 {
				windows = subs
			} else {
				s, _ := im.Section(fsimage.SectionINode)
				windows = append(windows, s)
			}
			const budget = 4096
			got := make([]uint64, len(serial))
			var mu sync.Mutex
			var wg sync.WaitGroup
			var firstErr error
			base := uint64(0)
			batches := 0
			for _, w := range windows {
				var count uint64
				small := 0
				must(t, im.Frames(ctx, w, budget, func(f *fsimage.Frames) error {
					batches++
					if f.First != count || f.Len() == 0 {
						t.Errorf("batch at %d after %d records holds %d", f.First, count, f.Len())
					}
					if f.Bytes()-len(f.Record(f.Len()-1)) >= budget {
						t.Errorf("batch at %d overshoots its budget: %d bytes", f.First, f.Bytes())
					}
					if small > 0 {
						t.Errorf("a batch of %d bytes, under budget, was not the window's last", small)
					}
					if f.Bytes()+8*f.Len() < budget {
						small = f.Bytes()
					}
					count += uint64(f.Len())
					at := base + f.First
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
				base += count
			}
			wg.Wait()
			must(t, firstErr)
			if !slices.Equal(got, serial) || batches < 10 {
				t.Errorf("framed decode differs from serial (%d batches)", batches)
			}
			// Directory frames.
			dir, _ := im.Section(fsimage.SectionINodeDir)
			var edges int
			var e fsimage.DirEntry
			must(t, im.Frames(ctx, dir, budget, func(f *fsimage.Frames) error {
				for i := range f.Len() {
					must(t, fsimage.DecodeDirEntry(f.Record(i), &e))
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
	ns, _ := im.Section(fsimage.SectionNSInfo)
	if err := im.Frames(context.Background(), ns, 1, func(*fsimage.Frames) error { return nil }); err == nil {
		t.Error("framed NS_INFO")
	}
	s, _ := im.Section(fsimage.SectionINode)
	s.Offset++
	if err := im.Frames(context.Background(), s, 1, func(*fsimage.Frames) error { return nil }); err == nil {
		t.Error("framed an arbitrary range")
	}
}

func TestSynthetic(t *testing.T) {
	spec := fsimagetest.Synthetic{INodes: 1001, FanOut: 2, Width: 9, IDStride: 1000, NameLen: 20, BlockBytes: 5}
	b, st := synthetic(t, spec)
	im := mustOpen(t, b)
	if st.Dirs != 101 || st.Files != 900 || st.Edges != 1000 || st.Length != 4500 || st.LastID != fsimage.RootID+1000*1000 {
		t.Errorf("stats %+v", st)
	}
	last, num, err := im.INodeSectionHeader()
	must(t, err)
	if last != st.LastID || num != 1001 {
		t.Errorf("header %d %d", last, num)
	}
	var length int64
	must(t, im.INodes(context.Background(), func(n *fsimage.INode) error {
		length += n.Length
		if n.ID != fsimage.RootID && len(n.Name) != 20 {
			t.Fatalf("name %q", n.Name)
		}
		return nil
	}))
	got := reachable(t, im)
	if length != 4500 || got[fsimage.TypeFile] != 900 || got[fsimage.TypeDirectory] != 100 {
		t.Errorf("length %d reachable %v", length, got)
	}
}

// ScaleEnv, set to an inode count, makes TestSyntheticScale stream a
// synthetic image of that size to a temporary file and decode it.
const ScaleEnv = "SWATH_HDFS_FSIMAGE_SCALE"

func TestSyntheticScale(t *testing.T) {
	n, err := strconv.Atoi(os.Getenv(ScaleEnv))
	if err != nil || n < 1 {
		t.Skipf("set %s to an inode count", ScaleEnv)
	}
	path := filepath.Join(t.TempDir(), "scale.img")
	f, err := os.Create(path)
	must(t, err)
	start := time.Now()
	st, err := fsimagetest.WriteSynthetic(f, fsimagetest.Synthetic{INodes: n, FanOut: 16, Width: 1000, NameLen: 24, IDStride: 5,
		BlockBytes: 1 << 20, Options: fsimagetest.Options{SubSection: max(n/8, 1)}})
	must(t, err)
	must(t, f.Close())
	info, err := os.Stat(path)
	must(t, err)
	var ms runtime.MemStats
	runtime.ReadMemStats(&ms)
	t.Logf("wrote %d inodes (%d dirs, %d edges), %d bytes, in %v; heap in use %d MiB",
		n, st.Dirs, st.Edges, info.Size(), time.Since(start).Round(time.Millisecond), ms.HeapInuse>>20)
	r, err := os.Open(path)
	must(t, err)
	defer r.Close()
	im, err := fsimage.Open(r, info.Size())
	must(t, err)
	start = time.Now()
	var got atomic.Int64
	var wg sync.WaitGroup
	for _, w := range im.INodeSubsections() {
		wg.Go(func() {
			must(t, im.INodesIn(context.Background(), w, func(*fsimage.INode) error { got.Add(1); return nil }))
		})
	}
	wg.Wait()
	edges := 0
	must(t, im.Directories(context.Background(), func(e *fsimage.DirEntry) error { edges += len(e.Children); return nil }))
	if got.Load() != int64(n) || edges != n-1 {
		t.Errorf("decoded %d inodes and %d edges", got.Load(), edges)
	}
	t.Logf("decoded %d windows and the directory section in %v", len(im.INodeSubsections()), time.Since(start).Round(time.Millisecond))
}

// TestFramesCountRecordOffsets: a batch's budget counts each record's
// offset, so a run of empty records cannot grow one batch without bound.
func TestFramesCountRecordOffsets(t *testing.T) {
	img := fsimagetest.Sample(fsimagetest.Options{Codec: fsimagetest.Zlib})
	b := rewrite(t, img, "INODE_DIR", func([]byte) []byte { return zlibSection(make([]byte, 100000)) })
	im := mustOpen(t, b)
	dir, _ := im.Section(fsimage.SectionINodeDir)
	const budget = 4096
	n := 0
	must(t, im.Frames(context.Background(), dir, budget, func(f *fsimage.Frames) error {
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
