// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"bufio"
	"context"
	"os"
	"path/filepath"
	"runtime/debug"
	"strconv"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/importer"
	ft "github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage/fsimagetest"
)

// ScaleEnv enables TestHDFSScale: an inode count, for a synthetic
// namespace written first, or the path of an image to import.
const ScaleEnv = "SWATH_HDFS_SCALE"

// TestHDFSScale imports an image into a local dataset at 1, 2 and 4
// workers, logging each phase's time, the index's bytes per inode, the
// rows per second, the Parquet bytes and the peak RSS of the import (the
// process's peak is reset before each).
func TestHDFSScale(t *testing.T) {
	env := os.Getenv(ScaleEnv)
	if env == "" {
		t.Skip(ScaleEnv + " is not set")
	}
	path := env
	if n, err := strconv.Atoi(env); err == nil {
		path = writeSynthetic(t, n)
	}
	fi, err := os.Stat(path)
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("%s: %d image bytes", path, fi.Size())
	for _, workers := range []int{1, 2, 4} {
		out := filepath.Join(t.TempDir(), "ds")
		debug.FreeOSMemory()
		resetPeakRSS()
		rep, err := Run(context.Background(), Options{Image: path, Nameservice: "scale", Common: importer.Common{Workers: workers, Destination: importer.Destination{Out: out}}})
		if err != nil {
			t.Fatal(err)
		}
		st, ix, w := rep.HDFS, rep.HDFS.Index, rep.HDFS.Walk
		t.Logf("workers=%d: wall %d ms: open %d ms (hash %d ms beside it; inodes %d ms, dirs %d ms, link %d ms, order %d ms), "+
			"walk and encode %d ms (%.0f rows/s; encoder wait %d ms, frontier wait %d ms), publish %d ms; %d rows, %d parts, %d Parquet bytes; "+
			"index %d bytes (%.1f an inode), peak RSS %d MiB",
			workers, rep.Timings.WallMs, st.OpenMs, st.HashMs, ix.INodeMs, ix.DirMs, ix.LinkMs, ix.OrderMs,
			w.Ms, float64(rep.Rows)/(float64(w.Ms)/1000), w.EncoderWaitMs, w.FrontierWaitMs, rep.Timings.PublishMs,
			rep.Rows, rep.Parts, rep.ParquetBytes, ix.Bytes, float64(ix.Bytes)/float64(ix.INodes), peakRSS(t)>>20)
		if rep.Rows != st.Namespace.Files+st.Namespace.Dirs+st.Namespace.Symlinks {
			t.Fatalf("%d rows of %+v", rep.Rows, st.Namespace)
		}
		if err := os.RemoveAll(out); err != nil {
			t.Fatal(err)
		}
	}
}

// writeSynthetic writes a synthetic namespace of n inodes.
func writeSynthetic(t *testing.T, n int) string {
	path := filepath.Join(t.TempDir(), "fsimage")
	f, err := os.Create(path)
	if err != nil {
		t.Fatal(err)
	}
	w := bufio.NewWriterSize(f, 1<<20)
	syn, err := ft.WriteSynthetic(w, ft.Synthetic{INodes: n, FanOut: 8, Width: 1000, BlockBytes: 1 << 20})
	if err == nil {
		err = w.Flush()
	}
	if cerr := f.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatal(err)
	}
	t.Logf("synthetic: %d inodes (%d dirs, %d files)", n, syn.Dirs, syn.Files)
	return path
}

// resetPeakRSS resets the process's peak resident set where Linux allows
// it (clear_refs 5).
func resetPeakRSS() { _ = os.WriteFile("/proc/self/clear_refs", []byte("5"), 0) }

// peakRSS is the process's peak resident set (VmHWM), 0 where /proc does
// not say.
func peakRSS(t *testing.T) int64 {
	b, err := os.ReadFile("/proc/self/status")
	if err != nil {
		return 0
	}
	for line := range strings.Lines(string(b)) {
		if v, ok := strings.CutPrefix(line, "VmHWM:"); ok {
			kb, err := strconv.ParseInt(strings.TrimSuffix(strings.TrimSpace(v), " kB"), 10, 64)
			if err != nil {
				t.Fatal(err)
			}
			return kb << 10
		}
	}
	return 0
}
