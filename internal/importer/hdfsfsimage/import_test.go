// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"bufio"
	"compress/gzip"
	"context"
	"encoding/json"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"slices"
	"strconv"
	"strings"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	ft "github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage/fsimagetest"
	"github.com/varveio/swath/reader"
)

// The checkpoint Hadoop saved, and the VERSION file beside it
// (testdata/README.md).
var hadoopImage, hadoopVersion = filepath.Join("testdata", "fsimage"), filepath.Join("testdata", "VERSION")

// openBlocks are the block counts of the files being written when the
// checkpoint was saved, which WebHDFS does not list; any other file has its
// length over its block size.
var openBlocks = map[string]int64{"/uc/open.log": 2, "/uc/open-small.log": 1, "/uc/append-open.log": 1,
	"/snapuc/open-snap.log": 1, "/uc/renamed-open.log": 1, "/uc/dir-renamed/open-in-dir.log": 1}

// webHDFS is the namespace of hadoopImage as WebHDFS listed it: the rows an
// import must have under prefix, as describe renders them.
func webHDFS(t *testing.T, prefix string) []string {
	t.Helper()
	f, err := os.Open(filepath.Join("testdata", "webhdfs.jsonl.gz"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	var rows []row
	for s := bufio.NewScanner(z); s.Scan(); {
		var r struct {
			Path, Type, Perm, Owner, Group, Symlink string
			Length                                  int64
			Repl                                    uint32
			Mtime                                   int64 `json:"mtime_ms"`
			Atime                                   int64 `json:"atime_ms"`
			BlockSize                               int64 `json:"block_size"`
			FileID                                  int64 `json:"file_id"`
		}
		if err := json.Unmarshal(s.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		mode, err := strconv.ParseUint(r.Perm, 8, 32)
		if err != nil {
			t.Fatal(err)
		}
		e := entry{Mtime: r.Mtime * 1000, Atime: r.Atime * 1000, Mode: uint32(mode), Owner: r.Owner, Group: r.Group, Inode: r.FileID, Present: hasOwner | hasGroup}
		if r.Atime != 0 {
			e.Present |= hasAtime
		}
		key := r.Path[1:]
		switch r.Type {
		case "DIRECTORY":
			e.Kind, key = kindDir, key+"/"
		case "SYMLINK":
			e.Kind, e.LinkTarget = kindSymlink, r.Symlink
			e.Present |= hasSize | hasLink
		case "FILE":
			e.Kind, e.Size, e.Repl = kindFile, r.Length, r.Repl
			e.Present |= hasSize | hasReplication | hasBlocks
			var open bool
			if e.Blocks, open = openBlocks[r.Path]; !open {
				e.Blocks = (r.Length + r.BlockSize - 1) / r.BlockSize
			}
		default:
			t.Fatalf("%s: type %q", r.Path, r.Type)
		}
		if strings.HasPrefix(key, prefix) && key != prefix && r.Path != "/" {
			rows = append(rows, row{Key: key, Data: e})
		}
	}
	slices.SortFunc(rows, func(a, b row) int { return strings.Compare(a.Key, b.Key) })
	return described(rows)
}

func described(rows []row) []string {
	out := make([]string, len(rows))
	for i := range rows {
		out[i] = describe(&rows[i], 0)
	}
	return out
}

func compare(t *testing.T, got, want []string) {
	t.Helper()
	for i := range min(len(got), len(want)) {
		if got[i] != want[i] {
			t.Fatalf("row %d:\n got %s\nwant %s", i, got[i], want[i])
		}
	}
	if len(got) != len(want) {
		t.Fatalf("%d rows, want %d", len(got), len(want))
	}
}

// TestHadoopImage: an image Hadoop saved holds what the NameNode listed,
// whole and under a directory, read by one worker or by several in small
// batches.
func TestHadoopImage(t *testing.T) {
	for _, prefix := range []string{"", "snap/", "names/a/", "deep/d01/d02/"} {
		want := webHDFS(t, prefix)
		if len(want) == 0 {
			t.Fatalf("nothing under %s", prefix)
		}
		for workers, frame := range map[int]int{1: frameBytes, 4: 4096} {
			im, err := loadFile(Options{Image: hadoopImage, Common: importer.Common{Prefix: prefix, Workers: workers}}, frame)
			if err != nil {
				t.Fatal(err)
			}
			compare(t, described(drain(t, im)), want)
			if im.rep.Counts.Unreachable == 0 {
				t.Fatal("no inode only a snapshot keeps: the image tests less than it did")
			}
		}
	}
}

// into is the shared options of an import into out.
func into(out string) importer.Common {
	return importer.Common{Destination: importer.Destination{Out: out}}
}

// TestRun imports the image Hadoop saved and reads the dataset back: its
// rows, its manifest and the report.
func TestRun(t *testing.T) {
	for _, prefix := range []string{"", "snap/"} {
		out := filepath.Join(t.TempDir(), "ds")
		opt := Options{Common: into(out), Image: hadoopImage, Nameservice: "ns1", VersionFile: hadoopVersion}
		opt.Prefix, opt.PartSize = prefix, 1
		rep, err := Run(t.Context(), opt)
		if err != nil {
			t.Fatal(err)
		}
		d, err := reader.OpenDir(t.Context(), out, seekparquet.OpenOptions{})
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		if err := d.CheckSchema(t.Context()); err != nil {
			t.Fatal(err)
		}
		spec, _ := reader.Schema(reader.HDFSEntriesV1)
		var got []string
		read, err := d.SeekParquet().Rows(t.Context(), seekparquet.Query{Columns: spec.ColumnNames(), Limit: 1000}, nil)
		if err != nil {
			t.Fatal(err)
		}
		for _, r := range read {
			e, err := reader.DecodeHDFSEntry(r)
			if err != nil {
				t.Fatal(err)
			}
			got = append(got, describeRead(&e))
		}
		want := webHDFS(t, prefix)
		compare(t, got, want)
		if rep.Rows != int64(len(want)) || rep.Counts.RowsEmitted != rep.Rows || rep.Parts < 2 || rep.Cuts != "written" {
			t.Errorf("report %+v", rep)
		}
		m := d.Metadata()
		uri, scope := "hdfs://ns1", "whole"
		if prefix != "" {
			uri, scope = uri+"/"+prefix, "prefix"
		}
		if *m.Source.Kind != "hdfs" || *m.Source.URI != uri || *m.Source.Container != "ns1" || *m.Scope.Kind != scope || !*m.Coverage.Complete ||
			m.Coverage.ListingStartedAt != nil || m.SourceTime != nil || m.OriginKind() != Name {
			t.Errorf("metadata %+v, source %+v", m, m.Source)
		}
		var o Origin
		if err := json.Unmarshal(m.Origin, &o); err != nil {
			t.Fatal(err)
		}
		if want := (Origin{Kind: Name, Image: "fsimage", ImageBytes: 59597, LayoutVersion: -67, NamespaceID: 354368733, TransactionID: 1870,
			ImageSHA256: "79765197894c7d89b6ac204446c1e7a189f57bce9ff014cebb844292ca4d9b43",
			ClusterID:   "CID-0538f6ef-8e00-4e7c-9b94-2a266e9f01c4", BlockPoolID: "BP-1494894626-172.18.0.2-1797077822815"}); o != want || o != *rep.Image {
			t.Errorf("origin %+v, want %+v", o, want)
		}
	}
}

// describeRead is describe of a row read back.
func describeRead(e *reader.HDFSEntry) string {
	r := row{Key: string(e.Key), Data: entry{Mtime: e.LastModified.UnixMicro(), Mode: e.Mode, Inode: int64(e.Inode)}}
	d := &r.Data
	d.Kind = inodeKind(slices.Index(kindNames[:], e.Kind))
	if e.Size != nil {
		d.Size, d.Present = *e.Size, d.Present|hasSize
	}
	if e.Owner != nil {
		d.Owner, d.Present = *e.Owner, d.Present|hasOwner
	}
	if e.Group != nil {
		d.Group, d.Present = *e.Group, d.Present|hasGroup
	}
	if e.Replication != nil {
		d.Repl, d.Present = *e.Replication, d.Present|hasReplication
	}
	if e.BlockCount != nil {
		d.Blocks, d.Present = *e.BlockCount, d.Present|hasBlocks
	}
	if e.AccessedAt != nil {
		d.Atime, d.Present = e.AccessedAt.UnixMicro(), d.Present|hasAtime
	}
	if e.LinkTarget != nil {
		d.LinkTarget, d.Present = string(*e.LinkTarget), d.Present|hasLink
	}
	return describe(&r, 0)
}

// TestRunLongest: names and targets of the longest path HDFS takes, 8,000
// characters of three bytes, are written.
func TestRunLongest(t *testing.T) {
	longest := []byte(strings.Repeat("€", 8000))
	img := chain(0, 0, ft.INode{Type: ft.Symlink, Name: longest, Target: longest})
	rep, err := Run(t.Context(), Options{Common: into(filepath.Join(t.TempDir(), "ds")), Image: writeImage(t, img), Nameservice: "ns"})
	if err != nil || rep.Rows != 1 {
		t.Fatalf("%v, report %+v", err, rep)
	}
}

// TestRunEmpty: a namespace that is its root alone, and an empty directory
// of one, are complete datasets of no rows.
func TestRunEmpty(t *testing.T) {
	entered := chain(0, 0)
	entered.Dirs = []ft.DirEntry{{Parent: ft.RootID}}
	for _, c := range []struct {
		name, prefix string
		img          *ft.Image
	}{{"root without an entry", "", chain(0, 0)}, {"root with an empty entry", "", entered}, {"empty directory", "aa/", chain(1, 2)}} {
		out := filepath.Join(t.TempDir(), "ds")
		opt := Options{Common: into(out), Image: writeImage(t, c.img), Nameservice: "ns"}
		opt.Prefix = c.prefix
		if rep, err := Run(t.Context(), opt); err != nil || rep.Rows != 0 || !dataset.Committed(out) {
			t.Errorf("%s: report %+v, %v", c.name, rep, err)
		}
	}
}

// TestRunChecksOutputFirst: an -o the import may not write is refused
// before the image, which can take minutes to index, is read.
func TestRunChecksOutputFirst(t *testing.T) {
	out := t.TempDir()
	if err := os.WriteFile(filepath.Join(out, "notes.txt"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := Run(t.Context(), Options{Common: into(out), Image: filepath.Join(out, "missing"), Nameservice: "ns"}); !errors.Is(err, dataset.ErrNotEmpty) {
		t.Fatalf("%v, want -o refused", err)
	}
}

// TestRunCanceled: a canceled import stops, and leaves no dataset.
func TestRunCanceled(t *testing.T) {
	ctx, cancel := context.WithCancel(t.Context())
	cancel()
	out := filepath.Join(t.TempDir(), "ds")
	if _, err := Run(ctx, Options{Common: into(out), Image: hadoopImage, Nameservice: "ns"}); !errors.Is(err, context.Canceled) || dataset.Committed(out) {
		t.Fatalf("%v, committed %t", err, dataset.Committed(out))
	}
}

// TestPrefixRefused: --prefix is the key of a directory the image has.
func TestPrefixRefused(t *testing.T) {
	for prefix, want := range map[string]string{
		"data/small.txt/": "names no directory", "nope/": "names no directory", "link/to-dir/": "names no directory",
		"data": "ends in /", "a//b/": "is empty", "a/../": "is empty", "/a/": "is empty", "a\xff/": "not UTF-8",
	} {
		if _, err := loadFile(Options{Image: hadoopImage, Common: importer.Common{Prefix: prefix}}, frameBytes); err == nil || !strings.Contains(err.Error(), want) {
			t.Errorf("%q: %v, want a refusal saying %q", prefix, err, want)
		}
	}
}

const goodVersion = "#a comment\nnamespaceID=354368733\nclusterID=CID-1\nblockpoolID=BP-1\nstorageType=NAME_NODE\ncTime=0\nlayoutVersion=-67\n"

// TestVersionFile: the image's VERSION file names its cluster and block
// pool, its values unescaped as Java reads them; one of another namespace,
// or that no NameNode writes, is refused.
func TestVersionFile(t *testing.T) {
	load := func(content string) (*job, error) {
		p := filepath.Join(t.TempDir(), "VERSION")
		if err := os.WriteFile(p, []byte(content), 0o644); err != nil {
			t.Fatal(err)
		}
		return loadFile(Options{Image: hadoopImage, VersionFile: p}, frameBytes)
	}
	// As Hadoop 3.4.3's Storage.writeProperties writes these values.
	im, err := load(strings.NewReplacer("CID-1", `CID-a\=b\#c\!d \u00E9`, "BP-1", `BP-7-2001\:db8\:0\:0\:0\:0\:0\:1%eth0-17`).Replace(goodVersion))
	if err != nil || im.origin.ClusterID != "CID-a=b#c!d é" || im.origin.BlockPoolID != "BP-7-2001:db8:0:0:0:0:0:1%eth0-17" {
		t.Fatalf("%v, origin %+v", err, im.origin)
	}
	for _, c := range []struct{ old, new, want string }{
		{"354368733", "7", "the image is of namespace 354368733"},
		{"354368733", "x", "namespaceID: "},
		{"CID-1", "", "clusterID: empty"},
		{"BP-1", "", "blockpoolID: empty"},
		{"BP-1", `BP-1\`, "blockpoolID: a line continues"},
		{"CID-1", `CID-\u00G9`, "clusterID: a malformed"},
		{"NAME_NODE", "DATA_NODE", "not a NameNode's"},
		{"clusterID=CID-1\n", "", "no clusterID"},
		{"cTime", "clusterID", "clusterID appears twice"},
		{"#a comment", "a comment", "not key=value"},
		{"#a comment", "#" + strings.Repeat("a", maxVersionFile), fmt.Sprintf("over %d bytes", maxVersionFile)},
	} {
		if _, err := load(strings.Replace(goodVersion, c.old, c.new, 1)); err == nil || !strings.Contains(err.Error(), c.want) {
			t.Errorf("%s for %s: %v, want an error saying %q", c.new[:min(len(c.new), 20)], c.old, err, c.want)
		}
	}
}
