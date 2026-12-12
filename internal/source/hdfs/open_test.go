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

	"github.com/varveio/swath/internal/schema"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/hdfs/hdfstest"
)

// emitter lists a walk depth first, expanding each child where it is
// spliced: the order stage's sequence, without its concurrency.
type emitter struct {
	ctx  context.Context
	o    *Opened
	rows []schema.Row[Entry]
}

func (e *emitter) Rows(rows []schema.Row[Entry]) error {
	e.rows = append(e.rows, rows...)
	return nil
}

func (e *emitter) Child(r rng) error { return e.o.walk.Expand(e.ctx, r, e) }

// list is every row of o's walk, in the order emitted.
func list(t testing.TB, ctx context.Context, o *Opened) []schema.Row[Entry] {
	t.Helper()
	e := &emitter{ctx: ctx, o: o}
	if err := o.walk.Expand(ctx, o.walk.Root(), e); err != nil {
		t.Fatal(err)
	}
	return e.rows
}

// rowsOf reduces rows to hdfstest's form.
func rowsOf(rows []schema.Row[Entry]) []hdfstest.Row {
	out := make([]hdfstest.Row, len(rows))
	for i := range rows {
		e := &rows[i].Data
		r := hdfstest.Row{Key: rows[i].Key, Kind: e.Kind.String(), Mtime: e.Mtime, Mode: e.Mode, Inode: uint64(e.Inode)}
		if e.Has(HasSize) {
			r.Size = &e.Size
		}
		if e.Has(HasAtime) {
			r.Atime = &e.Atime
		}
		if e.Has(HasOwner) {
			r.Owner = &e.Owner
		}
		if e.Has(HasGroup) {
			r.Group = &e.Group
		}
		if e.Has(HasReplication) {
			r.Replication = &e.Repl
		}
		if e.Has(HasBlocks) {
			r.Blocks = &e.Blocks
		}
		if e.Has(HasLink) {
			r.Link = &e.LinkTarget
		}
		out[i] = r
	}
	return out
}

// TestFixtureParity lists each checked-in variant's image and compares
// every row, in order, with the WebHDFS walk of the same namespace (the
// oracle's keys sorted by their bytes), and the report's counts with it.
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

// checkParity lists dir's image below prefix as Open does, serially, and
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
		o, err := open(ctx, "hdfs://emu/"+prefix, Options{Image: filepath.Join(dir, "fsimage"), VersionFile: filepath.Join(dir, "VERSION"), Workers: c.workers}, c.t)
		if err != nil {
			t.Fatal(err)
		}
		want := hdfstest.Want(t, dir, prefix)
		hdfstest.Compare(t, rowsOf(list(t, ctx, o)), want)
		rep := o.Report()
		st := rep.Stats.(*Stats)
		if !rep.Coverage.Complete || st.Rows != int64(len(want)) || st.Selected.Entries() != int64(len(want)) {
			t.Fatalf("%s: coverage %+v, %d rows of %d, want %d", c.name, rep.Coverage, st.Rows, st.Selected.Entries(), len(want))
		}
		if st.VersionFile == nil || st.VersionFile.NamespaceID != st.Image.NamespaceID || st.Unreachable <= 0 || st.Index.Resolved == 0 {
			t.Fatalf("%s: stats %+v: want the VERSION file's IDs, unreachable snapshot inodes and resolved references", c.name, st)
		}
		if m := st.Index.INodeDecode.Mode; c.mode != "" && m != c.mode && m != ModeSubsections {
			t.Fatalf("%s: decoded %s", c.name, m)
		}
		if w := st.Selected.WidestDir; w > int64(c.t.chunk) && st.Segments < (w-1)/int64(c.t.chunk) {
			t.Fatalf("%s: %d segments for a directory of %d children", c.name, st.Segments, w)
		}
	}
}

// TestPrefix lists a directory of the namespace: its subtree, keyed from
// the namespace root.
func TestPrefix(t *testing.T) {
	dir := filepath.Join("testdata", "emulator", "plain")
	for _, prefix := range []string{"snap/", "names/a/", "deep/d01/d02/"} {
		t.Run(prefix, func(t *testing.T) { checkParity(t, dir, prefix) })
	}
	for _, root := range []string{"hdfs://emu/data/small.txt", "hdfs://emu/nope/", "hdfs://emu/link/to-dir/"} {
		_, err := Open(context.Background(), root, Options{Image: filepath.Join(dir, "fsimage")})
		if !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), "names no directory") {
			t.Errorf("%s: %v", root, err)
		}
	}
}

// TestVersionFileMismatch: a VERSION file of another namespace refuses the
// run; the image's own is recorded with the asserted checkpoint time.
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
	_, err = Open(context.Background(), "hdfs://emu", Options{Image: image, VersionFile: other})
	if !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), "namespaceID") {
		t.Fatalf("another namespace's VERSION file: %v", err)
	}
	at := time.Date(2026, 12, 12, 11, 17, 20, 0, time.UTC)
	o, err := Open(context.Background(), "hdfs://emu", Options{Image: image, VersionFile: filepath.Join(dir, "VERSION"), CheckpointTime: at})
	if err != nil {
		t.Fatal(err)
	}
	st := o.Report().Stats.(*Stats)
	if *st.VersionFile != v || !st.CheckpointTime.Equal(at) || st.CheckpointTimeEvidence != EvidenceAsserted {
		t.Fatalf("stats %+v", st)
	}
}
