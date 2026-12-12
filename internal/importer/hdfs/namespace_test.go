// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfs

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"
	"time"

	"github.com/varveio/swath/internal/importer/hdfs/hdfstest"
	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs"
)

// emitter lists a walk depth first, expanding each child where it is
// spliced: the order stage's sequence, without its concurrency.
type emitter struct {
	ctx  context.Context
	o    *namespace
	rows []schema.Row[hdfs.Entry]
}

func (e *emitter) Rows(rows []schema.Row[hdfs.Entry]) error {
	e.rows = append(e.rows, rows...)
	return nil
}

func (e *emitter) Child(r rng) error { return e.o.walk.Expand(e.ctx, r, e) }

// list is every row of o's walk, in the order emitted.
func list(t testing.TB, ctx context.Context, o *namespace) []schema.Row[hdfs.Entry] {
	t.Helper()
	e := &emitter{ctx: ctx, o: o}
	if err := o.walk.Expand(ctx, o.walk.Root(), e); err != nil {
		t.Fatal(err)
	}
	return e.rows
}

// rowsOf reduces rows to hdfstest's form.
func rowsOf(rows []schema.Row[hdfs.Entry]) []hdfstest.Row {
	out := make([]hdfstest.Row, len(rows))
	for i := range rows {
		e := &rows[i].Data
		r := hdfstest.Row{Key: rows[i].Key, Kind: e.Kind.String(), Mtime: e.Mtime, Mode: e.Mode, Inode: uint64(e.Inode)}
		if e.Has(hdfs.HasSize) {
			r.Size = &e.Size
		}
		if e.Has(hdfs.HasAtime) {
			r.Atime = &e.Atime
		}
		if e.Has(hdfs.HasOwner) {
			r.Owner = &e.Owner
		}
		if e.Has(hdfs.HasGroup) {
			r.Group = &e.Group
		}
		if e.Has(hdfs.HasReplication) {
			r.Replication = &e.Repl
		}
		if e.Has(hdfs.HasBlocks) {
			r.Blocks = &e.Blocks
		}
		if e.Has(hdfs.HasLink) {
			r.Link = &e.LinkTarget
		}
		out[i] = r
	}
	return out
}

// TestFixtureParity walks each checked-in variant's image and compares
// every row, in order, with the WebHDFS walk of the same namespace (the
// oracle's keys sorted by their bytes), and the stats' counts with it.
func TestFixtureParity(t *testing.T) {
	for _, dir := range hdfstest.Dirs(t, "testdata", false) {
		t.Run(filepath.Base(dir), func(t *testing.T) { checkParity(t, dir, "") })
	}
}

// TestHDFSEmulator is TestFixtureParity on the images in the directory
// SWATH_HDFS_EMULATOR names (scripts/ci/hdfs-local.sh OUTDIR).
func TestHDFSEmulator(t *testing.T) {
	for _, dir := range hdfstest.Dirs(t, "testdata", true) {
		t.Run(filepath.Base(dir), func(t *testing.T) { checkParity(t, dir, "") })
	}
}

// checkParity walks dir's image below prefix as an import does, serially, and
// framed in small batches with a tiny chunk (a sub-sectioned image stays
// windowed), comparing each with the oracle.
func checkParity(t *testing.T, dir, prefix string) {
	ctx := context.Background()
	small := tuning{frameBytes: 4096, chunk: 7}
	for _, c := range []struct {
		name    string
		workers int
		t       tuning
		mode    string
	}{{"default", 0, defaults, ""}, {"serial", 1, defaults, ModeSerial}, {"frames", 4, small, ModeFrames}} {
		o, err := load(ctx, Options{Image: filepath.Join(dir, "fsimage"), Nameservice: "emu", Prefix: prefix,
			VersionFile: filepath.Join(dir, "VERSION"), Workers: c.workers}, c.t)
		if err != nil {
			t.Fatal(err)
		}
		want := hdfstest.Want(t, dir, prefix)
		hdfstest.Compare(t, rowsOf(list(t, ctx, o)), want)
		st, complete := o.report()
		if !complete || st.Rows != int64(len(want)) || st.Selected.Entries() != int64(len(want)) {
			t.Fatalf("%s: complete %t, %d rows of %d, want %d", c.name, complete, st.Rows, st.Selected.Entries(), len(want))
		}
		if st.VersionFile == nil || st.VersionFile.NamespaceID != o.origin.NamespaceID || o.origin.ClusterID != st.VersionFile.ClusterID ||
			st.Unreachable <= 0 || st.Index.Resolved == 0 {
			t.Fatalf("%s: origin %+v, stats %+v: want the VERSION file's IDs, unreachable snapshot inodes and resolved references", c.name, o.origin, st)
		}
		if m := st.Index.INodeDecode.Mode; c.mode != "" && m != c.mode && m != ModeSubsections {
			t.Fatalf("%s: decoded %s", c.name, m)
		}
		if w := st.Selected.WidestDir; w > int64(c.t.chunk) && st.Segments < (w-1)/int64(c.t.chunk) {
			t.Fatalf("%s: %d segments for a directory of %d children", c.name, st.Segments, w)
		}
	}
}

// TestPrefix imports a directory of the namespace: its subtree, keyed
// from the namespace root. A prefix that is not an existing directory's
// key is refused.
func TestPrefix(t *testing.T) {
	dir := filepath.Join("testdata", "emulator", "plain")
	for _, prefix := range []string{"snap/", "names/a/", "deep/d01/d02/"} {
		t.Run(prefix, func(t *testing.T) { checkParity(t, dir, prefix) })
	}
	for prefix, want := range map[string]string{
		"data/small.txt/": "names no directory", "nope/": "names no directory", "link/to-dir/": "names no directory",
		"data": "want a key ending in /", "a//b/": "is empty", "a/../": "is empty", "/a/": "is empty",
	} {
		_, err := load(context.Background(), Options{Image: filepath.Join(dir, "fsimage"), Nameservice: "emu", Prefix: prefix}, defaults)
		if !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want a refusal saying %q", prefix, err, want)
		}
	}
}

// TestVersionFileMismatch: a VERSION file of another namespace refuses the
// import; the image's own is recorded in the origin, with the asserted
// checkpoint time.
func TestVersionFileMismatch(t *testing.T) {
	dir := filepath.Join("testdata", "emulator", "plain")
	b, err := os.ReadFile(filepath.Join(dir, "VERSION"))
	if err != nil {
		t.Fatal(err)
	}
	v, err := ParseVersionFile(b)
	if err != nil {
		t.Fatal(err)
	}
	other := filepath.Join(t.TempDir(), "VERSION")
	if err := os.WriteFile(other, []byte(strings.Replace(string(b), "namespaceID=", "namespaceID=1", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	image := filepath.Join(dir, "fsimage")
	_, err = load(context.Background(), Options{Image: image, Nameservice: "emu", VersionFile: other}, defaults)
	if !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), "namespaceID") {
		t.Fatalf("another namespace's VERSION file: %v", err)
	}
	at := time.Date(2026, 12, 12, 11, 17, 20, 0, time.UTC)
	o, err := load(context.Background(), Options{Image: image, Nameservice: "emu", VersionFile: filepath.Join(dir, "VERSION"), CheckpointTime: at}, defaults)
	if err != nil {
		t.Fatal(err)
	}
	if g := o.origin; *o.stats.VersionFile != v || g.ClusterID != v.ClusterID || g.BlockpoolID != v.BlockpoolID ||
		!g.CheckpointTime.Equal(at) || g.CheckpointTimeEvidence != EvidenceAsserted || g.Image != "fsimage" || len(g.ImageSHA256) != 64 {
		t.Fatalf("origin %+v", g)
	}
}
