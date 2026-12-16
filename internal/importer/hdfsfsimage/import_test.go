// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package hdfsfsimage

import (
	"context"
	"encoding/json"
	"errors"
	"net/http"
	"net/http/httptest"
	"os"
	"path/filepath"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/importer"
	ft "github.com/varveio/swath/internal/importer/hdfsfsimage/fsimage/fsimagetest"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/internal/journal"
	"github.com/varveio/swath/objfile/s3/s3fake"
)

// TestRunToBucket imports an image into a bucket prefix: the parts and the
// cut file uploaded, the manifest naming them with the image's origin and
// no listing time, and nothing else left.
func TestRunToBucket(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "none"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "none"))
	dst := s3fake.New("out")
	srv := httptest.NewServer(dst)
	t.Cleanup(srv.Close)
	image := filepath.Join(t.TempDir(), "fsimage")
	if _, err := ft.Sample(ft.Options{}).WriteFile(image); err != nil {
		t.Fatal(err)
	}
	out := "s3://out/ds"
	rep, err := Run(context.Background(), Options{Image: image, Nameservice: "ns", Common: importer.Common{Workers: 2, PartSize: 1,
		Destination: importer.Destination{Out: out, Remote: &inventory.RemoteOutput{Location: out, Endpoint: srv.URL, Region: "us-east-1"}}}})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Rows != 8 || rep.Parts < 2 || rep.Cuts != "written" || rep.Origin == nil || rep.Origin.TransactionID != 4242 {
		t.Fatalf("report %+v", rep)
	}
	o, ok := dst.Get("ds/" + dataset.ManifestName)
	if !ok {
		t.Fatalf("no manifest: %q", dst.Names())
	}
	var m struct {
		Parts      []struct{ Path string } `json:"parts"`
		Extensions struct {
			Swath struct {
				Source   map[string]string `json:"source"`
				Coverage map[string]any    `json:"coverage"`
				Origin   Origin            `json:"origin"`
			} `json:"swath"`
		} `json:"extensions"`
	}
	if err := json.Unmarshal(o.Data, &m); err != nil {
		t.Fatal(err)
	}
	x := m.Extensions.Swath
	if x.Source["uri"] != "hdfs://ns" || x.Coverage["complete"] != true || x.Coverage["listing_started_at"] != nil || x.Origin != *rep.Origin || len(m.Parts) != rep.Parts {
		t.Fatalf("manifest %s", o.Data)
	}
	names := dst.Names()
	if len(names) != rep.Parts+2 {
		t.Fatalf("left %q: want the parts, the manifest and cuts.txt", names)
	}
	for _, p := range m.Parts {
		if _, ok := dst.Get("ds/" + p.Path); !ok {
			t.Errorf("the manifest names %s, not uploaded", p.Path)
		}
	}
}

// TestRunRefusesBucketOverwrite: --overwrite with a bucket -o is refused
// before the image is read, and the report redacts the destination.
func TestRunRefusesBucketOverwrite(t *testing.T) {
	out := "s3://user:secret@out/ds"
	rep, err := Run(context.Background(), Options{Image: "/nonexistent", Nameservice: "ns",
		Common: importer.Common{Destination: importer.Destination{Out: out, Overwrite: true, Remote: &inventory.RemoteOutput{Location: out}}}})
	if err == nil || !strings.Contains(err.Error(), "--overwrite") || strings.Contains(rep.Output, "secret") || rep.Origin != nil {
		t.Fatalf("%v, report %+v", err, rep)
	}
}

// TestRunChecksOutputFirst: a local -o the import may not write is refused
// before the image is read.
func TestRunChecksOutputFirst(t *testing.T) {
	out := t.TempDir()
	if err := os.WriteFile(filepath.Join(out, "notes.txt"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	rep, err := Run(context.Background(), Options{Image: filepath.Join(t.TempDir(), "nonexistent"), Nameservice: "ns", Common: importer.Common{Destination: importer.Destination{Out: out}}})
	if !errors.Is(err, dataset.ErrNotEmpty) || rep.Origin != nil {
		t.Fatalf("%v, report %+v: want -o refused before the image is read", err, rep)
	}
}

// TestRunWalkOnceBegun: an import whose publication fails before the
// walk, its output locked by another run, reports no walk.
func TestRunWalkOnceBegun(t *testing.T) {
	image := filepath.Join(t.TempDir(), "fsimage")
	if _, err := ft.Sample(ft.Options{}).WriteFile(image); err != nil {
		t.Fatal(err)
	}
	out := t.TempDir()
	lock, err := journal.TakeLock(out)
	if err != nil {
		t.Fatal(err)
	}
	defer lock.Release()
	rep, err := Run(context.Background(), Options{Image: image, Nameservice: "ns", Common: importer.Common{Destination: importer.Destination{Out: out}}})
	if err == nil || rep.HDFS == nil || rep.HDFS.Walk != nil {
		t.Fatalf("%v, stats %+v: want the lock refused and no walk reported", err, rep.HDFS)
	}
}

// TestLongLinkTarget: a symlink target as long as the longest path HDFS
// takes, 8000 Java chars of three UTF-8 bytes each, is imported.
func TestLongLinkTarget(t *testing.T) {
	img := sample()
	target := strings.Repeat("€", 8000)
	img.INodes = append(img.INodes, ft.INode{ID: 50, Type: ft.Symlink, Name: []byte("sec-l"), Target: []byte(target), Perm: img.INodes[1].Perm})
	img.Dirs[1].Children = append(img.Dirs[1].Children, 50)
	image := filepath.Join(t.TempDir(), "fsimage")
	if _, err := img.WriteFile(image); err != nil {
		t.Fatal(err)
	}
	rep, err := Run(context.Background(), Options{Image: image, Nameservice: "ns", Common: importer.Common{Destination: importer.Destination{Out: filepath.Join(t.TempDir(), "ds")}}})
	if err != nil || rep.Rows != 4 {
		t.Fatalf("%v, report %+v", err, rep)
	}
}

// TestUploadsDefault: with Uploads 0, a bucket import uploads its parts
// several at once (one per worker, up to 8), not one at a time.
func TestUploadsDefault(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "none"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "none"))
	dst := s3fake.New("out")
	var inFlight, most atomic.Int64
	srv := httptest.NewServer(http.HandlerFunc(func(w http.ResponseWriter, r *http.Request) {
		if r.Method == http.MethodPut {
			n := inFlight.Add(1)
			defer inFlight.Add(-1)
			for m := most.Load(); n > m && !most.CompareAndSwap(m, n); m = most.Load() {
			}
			time.Sleep(50 * time.Millisecond) // long enough for the next part's upload to start
		}
		dst.ServeHTTP(w, r)
	}))
	t.Cleanup(srv.Close)
	image := filepath.Join(t.TempDir(), "fsimage")
	if _, err := ft.Sample(ft.Options{}).WriteFile(image); err != nil {
		t.Fatal(err)
	}
	out := "s3://out/ds"
	rep, err := Run(context.Background(), Options{Image: image, Nameservice: "ns", Common: importer.Common{Workers: 4, PartSize: 1,
		Destination: importer.Destination{Out: out, Remote: &inventory.RemoteOutput{Location: out, Endpoint: srv.URL, Region: "us-east-1"}}}})
	if err != nil {
		t.Fatal(err)
	}
	if rep.Parts < 2 || most.Load() < 2 {
		t.Fatalf("%d parts, at most %d uploads at once", rep.Parts, most.Load())
	}
}
