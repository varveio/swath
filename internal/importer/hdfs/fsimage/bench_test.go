// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package fsimage_test

import (
	"context"
	"sync"
	"testing"

	"github.com/varveio/swath/internal/importer/hdfs/fsimage"
	"github.com/varveio/swath/internal/importer/hdfs/fsimage/fsimagetest"
)

// BenchmarkINodes decodes the INODE section of a writer-generated image of
// 200,000 inodes (eight INODE_SUB windows): serially, one goroutine per
// window, and framed serially into 1 MiB batches decoded by four workers,
// uncompressed and with DefaultCodec (no windows; framing inflates).
func BenchmarkINodes(b *testing.B) {
	const inodes = 200000
	for _, codec := range []fsimagetest.Codec{fsimagetest.None, fsimagetest.Zlib} {
		o := fsimagetest.Options{Codec: codec}
		if codec == fsimagetest.None {
			o.SubSection = inodes / 8
		}
		data, _ := synthetic(b, fsimagetest.Synthetic{INodes: inodes, FanOut: 8, Width: 100, NameLen: 16, IDStride: 3, BlockBytes: 1 << 20, Options: o})
		im := mustOpen(&testing.T{}, data)
		sec, _ := im.Section(fsimage.SectionINode)
		ctx := context.Background()
		count := func(b *testing.B, n int) {
			if n != inodes {
				b.Fatalf("decoded %d inodes", n)
			}
			b.SetBytes(sec.Length)
			b.ReportMetric(float64(b.Elapsed().Nanoseconds())/float64(b.N*inodes), "ns/inode")
		}
		b.Run(codec.String()+"/serial", func(b *testing.B) {
			n := 0
			for range b.N {
				n = 0
				if err := im.INodes(ctx, func(*fsimage.INode) error { n++; return nil }); err != nil {
					b.Fatal(err)
				}
			}
			count(b, n)
		})
		if subs := im.INodeSubsections(); len(subs) > 0 {
			b.Run(codec.String()+"/windows", func(b *testing.B) {
				var n int
				for range b.N {
					counts := make([]int, len(subs))
					var wg sync.WaitGroup
					for i, w := range subs {
						wg.Go(func() {
							if err := im.INodesIn(ctx, w, func(*fsimage.INode) error { counts[i]++; return nil }); err != nil {
								b.Error(err)
							}
						})
					}
					wg.Wait()
					n = 0
					for _, c := range counts {
						n += c
					}
				}
				count(b, n)
			})
		}
		b.Run(codec.String()+"/frames4", func(b *testing.B) {
			var n int
			for range b.N {
				batches := make(chan *fsimage.Frames, 8)
				counts := make([]int, 4)
				var wg sync.WaitGroup
				for i := range counts {
					wg.Go(func() {
						var x fsimage.INode
						for f := range batches {
							for r := range f.Len() {
								if err := fsimage.DecodeINode(f.Record(r), &x); err != nil {
									b.Error(err)
								}
								counts[i]++
							}
						}
					})
				}
				err := im.Frames(ctx, sec, 1<<20, func(f *fsimage.Frames) error { batches <- f; return nil })
				close(batches)
				wg.Wait()
				if err != nil {
					b.Fatal(err)
				}
				n = 0
				for _, c := range counts {
					n += c
				}
			}
			count(b, n)
		})
	}
}
