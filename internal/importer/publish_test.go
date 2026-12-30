// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"context"
	"errors"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/inventory"
	"github.com/varveio/swath/objfile/s3/s3fake"
)

// TestCheckParts: parts in strict key order pass; touching or overlapping
// parts are an invariant failure, and more than MaxParts a part limit.
func TestCheckParts(t *testing.T) {
	part := func(lo, hi dataset.Key) dataset.Part {
		return dataset.Part{PartInfo: dataset.PartInfo{MinKey: lo, MaxKey: hi}}
	}
	if err := checkParts([]dataset.Part{part("a", "b"), part("c", "d")}); err != nil {
		t.Fatal(err)
	}
	var inv *dataset.InvariantError
	for _, parts := range [][]dataset.Part{{part("a", "c"), part("c", "d")}, {part("a", "d"), part("b", "c")}} {
		if err := checkParts(parts); !errors.As(err, &inv) {
			t.Errorf("%v: %v", parts, err)
		}
	}
	if err := checkParts(make([]dataset.Part, dataset.MaxParts+1)); !errors.Is(err, dataset.ErrPartLimit) {
		t.Errorf("%d parts: %v", dataset.MaxParts+1, err)
	}
}

// TestScratchDir: the scratch directory goes under Scratch when given,
// else under the default.
func TestScratchDir(t *testing.T) {
	def, given := t.TempDir(), filepath.Join(t.TempDir(), "new")
	for _, c := range []struct{ scratch, parent string }{{"", def}, {given, given}} {
		dir, err := scratchDir(Destination{Scratch: c.scratch}, def)
		if err != nil || filepath.Dir(dir) != c.parent {
			t.Errorf("Scratch %q: %s, %v; want a directory in %s", c.scratch, dir, err, c.parent)
		}
	}
}

// TestCleanupOwned: an import that fails after its output directory was
// replaced (moved away, another run's directory in its place) removes
// nothing from the replacement: its parts are not this run's.
func TestCleanupOwned(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out")
	theirs := filepath.Join(out, dataset.Workspace, dataset.PartsDir, "other", "part-00000.parquet")
	boom := errors.New("boom")
	_, err := Publish(context.Background(), Destination{Out: out}, "swath/s3-objects/v1", func(context.Context, Output, string) ([]dataset.Part, dataset.Meta, error) {
		if err := os.Rename(out, out+".moved"); err != nil {
			if runtime.GOOS == "windows" {
				t.Skipf("Windows prevents renaming an open output directory: %v", err)
			}
			return nil, dataset.Meta{}, err
		}
		if err := os.MkdirAll(filepath.Dir(theirs), 0o755); err != nil {
			return nil, dataset.Meta{}, err
		}
		return nil, dataset.Meta{}, errors.Join(boom, os.WriteFile(theirs, []byte("x"), 0o644))
	})
	if !errors.Is(err, boom) {
		t.Fatalf("%v; want the producer's error", err)
	}
	if _, err := os.Stat(theirs); err != nil {
		t.Fatalf("the replacement's part was removed: %v", err)
	}
}

// TestCancelledBeforePublish: an import cancelled once its parts are encoded
// moves none of them into the dataset.
func TestCancelledBeforePublish(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out")
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	_, err := Publish(ctx, Destination{Out: out}, "swath/s3-objects/v1", func(_ context.Context, o Output, _ string) ([]dataset.Part, dataset.Meta, error) {
		cancel()
		p := dataset.Part{Path: filepath.Join(o.Dir, "part-00000.parquet"), PartInfo: dataset.PartInfo{Rows: 1, MinKey: "a", MaxKey: "a"}}
		return []dataset.Part{p}, dataset.Meta{}, errors.Join(os.MkdirAll(o.Dir, 0o755), os.WriteFile(p.Path, []byte("x"), 0o644))
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("%v; want context.Canceled", err)
	}
	if moved, _ := filepath.Glob(filepath.Join(out, dataset.DataDir, "*")); len(moved) != 0 {
		t.Errorf("the cancelled import left %q", moved)
	}
}

// TestCancelledBeforeBucketCommit: an import into a bucket cancelled once its
// parts are uploaded creates no manifest, and deletes them.
func TestCancelledBeforeBucketCommit(t *testing.T) {
	t.Setenv("AWS_ACCESS_KEY_ID", "test")
	t.Setenv("AWS_SECRET_ACCESS_KEY", "test")
	t.Setenv("AWS_CONFIG_FILE", filepath.Join(t.TempDir(), "none"))
	t.Setenv("AWS_SHARED_CREDENTIALS_FILE", filepath.Join(t.TempDir(), "none"))
	bucket := s3fake.New("out")
	srv := httptest.NewServer(bucket)
	defer srv.Close()
	ctx, cancel := context.WithCancel(t.Context())
	defer cancel()
	d := Destination{Out: "s3://out/ds", Remote: &inventory.RemoteOutput{Location: "s3://out/ds", Endpoint: srv.URL, Region: "us-east-1"}}
	_, err := Publish(ctx, d, "swath/s3-objects/v1", func(ctx context.Context, o Output, _ string) ([]dataset.Part, dataset.Meta, error) {
		defer cancel()
		a, err := o.Create(ctx, "r000001", 0)
		if err != nil {
			return nil, dataset.Meta{}, err
		}
		_, err = a.Write([]byte("x"))
		err = errors.Join(err, a.Sync(), a.Close())
		if len(bucket.Names()) != 1 {
			t.Errorf("%q in the bucket, want the part", bucket.Names())
		}
		p := dataset.Part{Path: a.Name(), Identity: a.Identity(), PartInfo: dataset.PartInfo{Rows: 1, Bytes: 1, MinKey: "a", MaxKey: "a"}}
		return []dataset.Part{p}, dataset.Meta{SchemaID: "swath/s3-objects/v1"}, err
	})
	if !errors.Is(err, context.Canceled) {
		t.Errorf("%v; want context.Canceled", err)
	}
	if left := bucket.Names(); len(left) != 0 {
		t.Errorf("the cancelled import left %q", left)
	}
}

// TestDiscardOwned: a failed import removes the parts it moved into data/, and
// no file it did not write there.
func TestDiscardOwned(t *testing.T) {
	out := filepath.Join(t.TempDir(), "out")
	other := filepath.Join(out, dataset.DataDir, "part-00001.parquet")
	_, err := Publish(t.Context(), Destination{Out: out}, "swath/s3-objects/v1", func(_ context.Context, o Output, _ string) ([]dataset.Part, dataset.Meta, error) {
		p := dataset.Part{Path: filepath.Join(o.Dir, "part-00000.parquet"), PartInfo: dataset.PartInfo{Rows: 1, MinKey: "a", MaxKey: "a"}}
		return []dataset.Part{p}, dataset.Meta{}, errors.Join(os.MkdirAll(o.Dir, 0o755), os.WriteFile(p.Path, []byte("x"), 0o644), os.WriteFile(other, nil, 0o644))
	})
	if err == nil {
		t.Fatal("a dataset of no schema was published")
	}
	if left, _ := filepath.Glob(filepath.Join(out, dataset.DataDir, "*")); len(left) != 1 || left[0] != other {
		t.Errorf("%v left %q, want %s alone", err, left, other)
	}
}
