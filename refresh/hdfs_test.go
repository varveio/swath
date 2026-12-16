// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh_test

import (
	"context"
	"errors"
	"maps"
	"path/filepath"
	"reflect"
	"slices"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/live"
	hdfssource "github.com/varveio/swath/internal/source/hdfs"
	"github.com/varveio/swath/internal/source/hdfs/webhdfs"
	"github.com/varveio/swath/internal/source/hdfs/webhdfstest"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/refresh"
	"github.com/varveio/swath/source"
)

// TestPrepareHDFS: an HDFS listing, of the whole namespace or of one of
// its directories, takes a refresh of a directory below its scope through
// the live store: the new version holds a fresh listing's rows in the
// ranges the refresh replaces, and the first listing's everywhere else.
// The ranges are the directory's subtree and the key of a file of its
// name, and both keys of each directory above it and below the scope: in
// a listing of a/, a refresh of a/b/ restates no row of a/, which it does
// not hold, and one of a/b/c/ restates a/b/. Changes outside them, to a
// directory above the scope among them, are not in the new version.
func TestPrepareHDFS(t *testing.T) {
	for _, c := range []struct {
		scope, prefix string
		replaced      []string // exact keys, then the prefix's subtree
	}{
		{"", "a/b/", []string{"a", "a/", "a/b"}},
		{"", "a/b/c/", []string{"a", "a/", "a/b", "a/b/", "a/b/c"}},
		{"a/", "a/b/", []string{"a/b"}},
		{"a/", "a/b/c/", []string{"a/b", "a/b/", "a/b/c"}},
	} {
		t.Run(c.scope+"|"+c.prefix, func(t *testing.T) {
			ctx := context.Background()
			ns := webhdfstest.New(t, 1)
			for _, p := range []string{"/a/1", "/a/b/1", "/a/b/c/1", "/a/b/c/d/1", "/a/bb", "/a/z/1", "/b/1"} {
				ns.Put(p, webhdfstest.File(1))
			}
			opt := hdfssource.Options{NameNodes: ns.URLs(), HTTPClient: ns.Client(), User: "alice"}
			list := func() string {
				ds := filepath.Join(t.TempDir(), "ds")
				if _, err := inventory.Run(ctx, inventory.Config{Output: inventory.OutputConfig{Dir: ds},
					Source: inventory.SourceConfig{URI: hdfssource.Root("emu", c.scope), Options: &opt}}); err != nil {
					t.Fatal(err)
				}
				return ds
			}
			ds := list()
			first := initialDigest(t, ds)

			// A change in each range the refresh may replace, and beside it.
			chmod := func(p string) { ns.Change(p, func(st *webhdfs.FileStatus) { st.Permission = "700" }) }
			for _, p := range []string{"/a", "/a/b", "/a/b/c", "/a/bb", "/a/z"} {
				chmod(p)
			}
			ns.Put("/a/b/c/new", webhdfstest.File(5))
			ns.Put("/a/b/new", webhdfstest.File(5))
			ns.Remove("/a/b/1")
			ns.Put("/a/z/new", webhdfstest.File(5))
			ns.Put("/b/new", webhdfstest.File(5))

			st, err := hdfssource.OpenLive(ctx, "emu", opt)
			if err != nil {
				t.Fatal(err)
			}
			src := (*source.Source)(live.NewBucketSource(st, nil))
			defer src.Close()
			res := prepareBucket(t, src, ds, first, c.prefix)
			var ranges []string
			for _, r := range res.Replaced {
				ranges = append(ranges, string(r.StartKey))
			}
			if want := append(slices.Clone(c.replaced), c.prefix); !slices.Equal(ranges, want) {
				t.Errorf("replaced ranges from %q, want %q", ranges, want)
			}

			in := func(k string) bool { return slices.Contains(c.replaced, k) || strings.HasPrefix(k, c.prefix) }
			want := rawRows(t, openDataset(t, ds, first), "")
			maps.DeleteFunc(want, func(k string, _ map[string]string) bool { return in(k) })
			fresh := list()
			for k, row := range rawRows(t, openDataset(t, fresh, initialDigest(t, fresh)), "") {
				if in(k) {
					want[k] = row
				}
			}
			compareRows(t, "the new version", rawRows(t, openDataset(t, ds, res.ManifestSHA256), ""), want)
			// The namespace the first listing read stays the dataset's.
			if got, base := openDataset(t, ds, res.ManifestSHA256).Metadata().HDFSNamespace, openDataset(t, ds, first).Metadata().HDFSNamespace; base == nil || !reflect.DeepEqual(got, base) {
				t.Errorf("hdfs_namespace %+v, the first listing's %+v", got, base)
			}
		})
	}
}

// TestPrepareHDFSRefuses: a listing of a directory takes no refresh of
// the directory itself, of a directory beside it or of a prefix that is
// no directory's key; a listing of another namespace (block pool), and
// one the NameNodes are behind, is ErrIncompatibleDataset.
func TestPrepareHDFSRefuses(t *testing.T) {
	ctx := context.Background()
	ns := webhdfstest.New(t, 1)
	for _, p := range []string{"/a/b/1", "/c/1"} {
		ns.Put(p, webhdfstest.File(1))
	}
	opt := hdfssource.Options{NameNodes: ns.URLs(), HTTPClient: ns.Client(), User: "alice"}
	ds := filepath.Join(t.TempDir(), "ds")
	if _, err := inventory.Run(ctx, inventory.Config{Output: inventory.OutputConfig{Dir: ds},
		Source: inventory.SourceConfig{URI: "hdfs://emu/a", Options: &opt}}); err != nil {
		t.Fatal(err)
	}
	// The listing records the namespace it read, as its NameNode said.
	if n := openDataset(t, ds, initialDigest(t, ds)).Metadata().HDFSNamespace; n == nil || *n.BlockPoolID != ns.NameNode(0).BlockPool || *n.ClusterID != "CID-1" {
		t.Fatalf("hdfs_namespace %+v", n)
	}
	st, err := hdfssource.OpenLive(ctx, "emu", opt)
	if err != nil {
		t.Fatal(err)
	}
	src := (*source.Source)(live.NewBucketSource(st, nil))
	defer src.Close()
	prepare := func(prefix string) error {
		_, err := refresh.Prepare(ctx, refresh.Request{Source: src, DatasetDir: ds, BaseManifestSHA256: initialDigest(t, ds), Prefix: []byte(prefix), Workers: 2})
		return err
	}
	for prefix, want := range map[string]error{"a/": refresh.ErrIncompatibleDataset, "c/": refresh.ErrIncompatibleDataset, "ab/": refresh.ErrIncompatibleDataset,
		"a/b": listing.ErrInvalidRequest, "a//": listing.ErrInvalidRequest} {
		if err := prepare(prefix); !errors.Is(err, want) {
			t.Errorf("prefix %q: %v, want %v", prefix, err, want)
		}
	}

	ns.NameNode(0).BlockPool = "BP-2-127.0.0.1-1"
	if err := prepare("a/b/"); !errors.Is(err, refresh.ErrIncompatibleDataset) || !strings.Contains(err.Error(), "block pool") {
		t.Errorf("another block pool: %v", err)
	}
}

// TestPrepareHDFSTwice: a refreshed version keeps the namespace the
// listing read, and so takes a refresh of its own.
func TestPrepareHDFSTwice(t *testing.T) {
	ctx := context.Background()
	ns := webhdfstest.New(t, 1)
	for _, p := range []string{"/a/1", "/b/1"} {
		ns.Put(p, webhdfstest.File(1))
	}
	opt := hdfssource.Options{NameNodes: ns.URLs(), HTTPClient: ns.Client(), User: "alice"}
	ds := filepath.Join(t.TempDir(), "ds")
	if _, err := inventory.Run(ctx, inventory.Config{Output: inventory.OutputConfig{Dir: ds},
		Source: inventory.SourceConfig{URI: "hdfs://emu", Options: &opt}}); err != nil {
		t.Fatal(err)
	}
	st, err := hdfssource.OpenLive(ctx, "emu", opt)
	if err != nil {
		t.Fatal(err)
	}
	src := (*source.Source)(live.NewBucketSource(st, nil))
	defer src.Close()
	first := initialDigest(t, ds)
	once := prepareBucket(t, src, ds, first, "a/")
	twice := prepareBucket(t, src, ds, once.ManifestSHA256, "b/")
	if got, base := openDataset(t, ds, twice.ManifestSHA256).Metadata().HDFSNamespace, openDataset(t, ds, first).Metadata().HDFSNamespace; base == nil || !reflect.DeepEqual(got, base) {
		t.Errorf("hdfs_namespace %+v, the listing's %+v", got, base)
	}
}
