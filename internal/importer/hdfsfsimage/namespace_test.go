// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/hdfsfsimage/hdfstest"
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

func (e *emitter) Child(r dirRange) error { return e.o.walk.Expand(e.ctx, r, e) }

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

// checkParity walks dir's image below prefix as an import does, with one
// worker, and with four in small frame batches and a tiny chunk, comparing
// each with the oracle.
func checkParity(t *testing.T, dir, prefix string) {
	ctx := context.Background()
	small := tuning{frameBytes: 4096, chunk: 7}
	for _, c := range []struct {
		name    string
		workers int
		t       tuning
	}{{"default", 0, defaults}, {"one worker", 1, defaults}, {"small frames", 4, small}} {
		o, err := load(ctx, Options{Image: filepath.Join(dir, "fsimage"), Nameservice: "emu", Common: importer.Common{Prefix: prefix, Workers: c.workers},
			VersionFile: filepath.Join(dir, "VERSION")}, c.t)
		if err != nil {
			t.Fatal(err)
		}
		want := hdfstest.Want(t, dir, prefix)
		hdfstest.Compare(t, rowsOf(list(t, ctx, o)), want)
		st := o.report()
		if st.Rows != int64(len(want)) || st.Selected.Entries() != int64(len(want)) {
			t.Fatalf("%s: %d rows of %d, want %d", c.name, st.Rows, st.Selected.Entries(), len(want))
		}
		if st.VersionFile == nil || st.VersionFile.NamespaceID != o.origin.NamespaceID || o.origin.ClusterID != st.VersionFile.ClusterID ||
			st.Unreachable <= 0 || st.Index.Resolved == 0 {
			t.Fatalf("%s: origin %+v, stats %+v: want the VERSION file's IDs, unreachable snapshot inodes and resolved references", c.name, o.origin, st)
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
		_, err := load(context.Background(), Options{Image: filepath.Join(dir, "fsimage"), Nameservice: "emu", Common: importer.Common{Prefix: prefix}}, defaults)
		if !errors.Is(err, source.ErrUnsupported) || !strings.Contains(err.Error(), want) {
			t.Errorf("%s: %v, want a refusal saying %q", prefix, err, want)
		}
	}
}

// TestVersionFileMismatch: a VERSION file of another namespace refuses the
// import; the image's own is recorded in the origin.
func TestVersionFileMismatch(t *testing.T) {
	dir := filepath.Join("testdata", "emulator", "plain")
	b, err := os.ReadFile(filepath.Join(dir, "VERSION"))
	if err != nil {
		t.Fatal(err)
	}
	v, err := parseVersionFile(b)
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
	o, err := load(context.Background(), Options{Image: image, Nameservice: "emu", VersionFile: filepath.Join(dir, "VERSION")}, defaults)
	if err != nil {
		t.Fatal(err)
	}
	if g := o.origin; *o.stats.VersionFile != v || g.ClusterID != v.ClusterID || g.BlockPoolID != v.BlockPoolID ||
		g.Image != "fsimage" || len(g.ImageSHA256) != 64 {
		t.Fatalf("origin %+v", g)
	}
}

// TestBlockPoolID: an asserted block pool ID is recorded; one
// that is no block pool's, or given with a VERSION file, is refused.
func TestBlockPoolID(t *testing.T) {
	dir := filepath.Join("testdata", "emulator", "plain")
	o, err := load(context.Background(), Options{Image: filepath.Join(dir, "fsimage"), Nameservice: "emu", BlockPoolID: "BP-7-127.0.0.1-1"}, defaults)
	if err != nil {
		t.Fatal(err)
	}
	if g := o.origin; g.BlockPoolID != "BP-7-127.0.0.1-1" || g.ClusterID != "" {
		t.Fatalf("origin %+v", g)
	}
	for _, id := range []string{"BP-7-2001:db8:0:0:0:0:0:1-1", "BP-7-fe80:0:0:0:0:0:0:1%br-1a_2-1", "BP-7-unknownIP-1"} {
		opt := Options{Image: "fsimage", Nameservice: "emu", BlockPoolID: id}
		if err := opt.check(); err != nil {
			t.Errorf("%s: %v", id, err)
		}
	}
	for _, opt := range []Options{
		{Image: "fsimage", Nameservice: "emu", BlockPoolID: "BP-7-127.0.0.1-1", VersionFile: filepath.Join(dir, "VERSION")},
		{Image: "fsimage", Nameservice: "emu", BlockPoolID: "CID-7"},
		{Image: "fsimage", Nameservice: "emu", BlockPoolID: "BP-"},
		{Image: "fsimage", Nameservice: "emu", BlockPoolID: "BP-7-127.0.0.1-1\n"},
		{Image: "fsimage", Nameservice: "emu", BlockPoolID: "BP-7-127.0.0.1"},
	} {
		if err := opt.check(); err == nil {
			t.Errorf("%+v: accepted", opt)
		}
	}
}

// TestParseVersionFile: values are unescaped as Java reads them; an
// empty clusterID or blockpoolID is refused.
func TestParseVersionFile(t *testing.T) {
	const good = "namespaceID=1\nclusterID=CID-1\nblockpoolID=BP-1\nstorageType=NAME_NODE\ncTime=0\nlayoutVersion=-67\n"
	if v, err := parseVersionFile([]byte(good)); err != nil || v.ClusterID != "CID-1" || v.BlockPoolID != "BP-1" {
		t.Fatalf("%+v, %v", v, err)
	}
	// As Hadoop 3.4.3's Storage.writeProperties wrote these values.
	escaped := strings.NewReplacer("CID-1", `CID-a\=b\#c\!d \u00E9`, "BP-1", `BP-1846270520-2001\:db8\:0\:0\:0\:0\:0\:1%eth0-1765536000000`).Replace(good)
	if v, err := parseVersionFile([]byte(escaped)); err != nil || v.ClusterID != "CID-a=b#c!d \u00e9" ||
		v.BlockPoolID != "BP-1846270520-2001:db8:0:0:0:0:0:1%eth0-1765536000000" || !blockPoolID.MatchString(v.BlockPoolID) {
		t.Fatalf("escaped: %+v, %v", v, err)
	}
	for name, c := range map[string]struct{ in, want string }{
		"empty clusterID":   {strings.Replace(good, "CID-1", "", 1), "clusterID: empty"},
		"empty blockpoolID": {strings.Replace(good, "BP-1", "", 1), "blockpoolID: empty"},
		"continued line":    {strings.Replace(good, "BP-1", `BP-1\`, 1), "blockpoolID: a line continues"},
		"bad \\u escape":    {strings.Replace(good, "CID-1", `CID-\u00G9`, 1), "clusterID: a malformed"},
	} {
		if _, err := parseVersionFile([]byte(c.in)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s: %v, want an error saying %q", name, err, c.want)
		}
	}
}

// TestMetaRefusesShortWalk: parts holding fewer rows than the selected
// subtree are no dataset to publish.
func TestMetaRefusesShortWalk(t *testing.T) {
	o := mustOpen(t, sample(), 1, defaults)
	parts := []dataset.Part{{PartInfo: dataset.PartInfo{Rows: 2}}}
	var inv *dataset.InvariantError
	if _, err := o.meta(Options{Nameservice: "ns"}, parts); !errors.As(err, &inv) {
		t.Fatalf("%v, want an invariant error", err)
	}
	parts[0].Rows = 3
	if m, err := o.meta(Options{Nameservice: "ns"}, parts); err != nil || !m.Coverage.Complete {
		t.Fatalf("%v, coverage %+v", err, m.Coverage)
	}
}
