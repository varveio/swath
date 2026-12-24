// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"context"
	"errors"
	"os"
	"path/filepath"
	"runtime"
	"testing"

	"github.com/varveio/swath/internal/dataset"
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
