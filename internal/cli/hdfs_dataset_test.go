// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package cli_test

import (
	"bufio"
	"compress/gzip"
	"encoding/json"
	"net/http"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/filter"
	"github.com/varveio/swath/internal/importer"
	"github.com/varveio/swath/internal/importer/hdfsfsimage"
	"github.com/varveio/swath/internal/importer/importertest"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/hdfs/hdfstest"
	"github.com/varveio/swath/reader"
)

// hadoopNamespace is the namespace of the importer's fixture image, as the
// NameNode that saved it listed it. Its one name that is not UTF-8, which a
// listing refuses, is left out.
func hadoopNamespace(t *testing.T) *hdfstest.Namespace {
	t.Helper()
	f, err := os.Open(filepath.Join("..", "importer", "hdfsfsimage", "testdata", "webhdfs.jsonl.gz"))
	if err != nil {
		t.Fatal(err)
	}
	defer f.Close()
	z, err := gzip.NewReader(f)
	if err != nil {
		t.Fatal(err)
	}
	ns := hdfstest.New()
	ns.Limit = 7
	for s := bufio.NewScanner(z); s.Scan(); {
		var r struct {
			Path, Type, Perm, Owner, Group, Symlink string
			Length                                  int64
			Repl                                    uint32
			Mtime                                   int64 `json:"mtime_ms"`
			Atime                                   int64 `json:"atime_ms"`
			FileID                                  int64 `json:"file_id"`
		}
		if err := json.Unmarshal(s.Bytes(), &r); err != nil {
			t.Fatal(err)
		}
		if !strings.HasPrefix(r.Path, "/rejects/") {
			ns.Put(r.Path, hdfstest.Status{Type: r.Type, Length: r.Length, ModificationTime: r.Mtime, AccessTime: r.Atime, Permission: r.Perm,
				Owner: r.Owner, Group: r.Group, Replication: r.Repl, FileID: r.FileID, Symlink: r.Symlink})
		}
	}
	return ns
}

func hdfsRows(t *testing.T, dir string) (*reader.Dataset, []reader.HDFSEntry) {
	t.Helper()
	d, err := reader.OpenDir(t.Context(), dir, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	if err := d.CheckSchema(t.Context()); err != nil {
		t.Fatal(err)
	}
	spec, _ := reader.Schema(reader.HDFSEntriesV1)
	rows, err := d.SeekParquet().Rows(t.Context(), seekparquet.Query{Columns: spec.ColumnNames(), Limit: 10000}, nil)
	if err != nil {
		t.Fatal(err)
	}
	var out []reader.HDFSEntry
	for _, r := range rows {
		e, err := reader.DecodeHDFSEntry(r)
		if err != nil {
			t.Fatal(err)
		}
		out = append(out, e)
	}
	return d, out
}

// TestHDFSDatasetIsTheImports: the dataset of a live listing is the one an
// import of the namespace's image makes, row for row but for block counts,
// under the same source.
func TestHDFSDatasetIsTheImports(t *testing.T) {
	t.Setenv(hdfs.TokenEnv, "")
	t.Setenv(hdfs.UserEnv, "alice")
	live, imported := filepath.Join(t.TempDir(), "live"), filepath.Join(t.TempDir(), "imported")
	opt := &hdfs.Options{NameNodes: []string{hadoopNamespace(t).NameNode(t, 0).URL}}
	if _, err := inventory.Run(t.Context(), inventory.Config{Source: inventory.SourceConfig{URI: "hdfs://ns1", Options: opt}, Output: inventory.OutputConfig{Dir: live}}); err != nil {
		t.Fatal(err)
	}
	if _, err := hdfsfsimage.Run(t.Context(), hdfsfsimage.Options{Image: filepath.Join("..", "importer", "hdfsfsimage", "testdata", "fsimage"), Nameservice: "ns1",
		Common: importertest.Completed(t, importer.Common{Destination: importer.Destination{Out: imported}})}); err != nil {
		t.Fatal(err)
	}
	ld, got := hdfsRows(t, live)
	id, all := hdfsRows(t, imported)
	var want []reader.HDFSEntry
	for _, e := range all {
		if key := string(e.Key); key == "rejects/" || !strings.HasPrefix(key, "rejects/") {
			e.BlockCount = nil
			want = append(want, e)
		}
	}
	if len(got) != len(want) || len(want) < 700 {
		t.Fatalf("%d rows, the import has %d", len(got), len(want))
	}
	for i := range want {
		if !reflect.DeepEqual(got[i], want[i]) {
			t.Fatalf("row %d:\n got %+v\nwant %+v", i, got[i], want[i])
		}
	}
	lm, im := ld.Metadata(), id.Metadata()
	if *lm.Source.Kind != *im.Source.Kind || *lm.Source.URI != *im.Source.URI || *lm.Source.Container != *im.Source.Container || !*lm.Coverage.Complete {
		t.Errorf("source %+v, the import's %+v", lm.Source, im.Source)
	}
}

// TestHDFSExclude: an excluded directory is not read, so not being allowed
// to is no gap; one that is read and refused leaves the dataset partial.
func TestHDFSExclude(t *testing.T) {
	t.Setenv(hdfs.TokenEnv, "")
	t.Setenv(hdfs.UserEnv, "alice")
	for _, exclude := range []bool{true, false} {
		ns := hdfstest.New()
		ns.Add("/a/", "/a/x", "/locked/", "/locked/y")
		ns.Fault = func(w http.ResponseWriter, r hdfstest.Request) bool {
			if r.Path != "/locked" {
				return false
			}
			hdfstest.Exception(w, http.StatusForbidden, "AccessControlException", "")
			return true
		}
		cfg := inventory.Config{Source: inventory.SourceConfig{URI: "hdfs://ns1", Options: &hdfs.Options{NameNodes: []string{ns.NameNode(t, 0).URL}}},
			Output: inventory.OutputConfig{Dir: filepath.Join(t.TempDir(), "ds")}}
		if exclude {
			cfg.Filter = &filter.Spec{Exclude: []string{"locked/**"}}
		}
		_, _ = inventory.Run(t.Context(), cfg)
		d, rows := hdfsRows(t, cfg.Output.Dir)
		unread, recorded := d.Metadata().Coverage.Unread, *d.Metadata().Coverage.Complete
		if recorded != exclude || (len(unread) == 0) != exclude || len(ns.Requests()) != map[bool]int{true: 2, false: 3}[exclude] {
			t.Errorf("excluded %t: complete %t, unread %+v, %d rows, %d requests", exclude, recorded, unread, len(rows), len(ns.Requests()))
		}
	}
}
