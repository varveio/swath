// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux || darwin

package inventory

import (
	"bytes"
	"context"
	"os"
	"path/filepath"
	"reflect"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/localfs"
	"github.com/varveio/swath/reader"
)

// TestHeldRootDirectory: a listing of a directory the caller holds records
// the directory's own facts, as ReadRootFacts reads them from the held
// handle, and they read back through the public metadata. A listing of the
// same directory by its path, which holds no handle, writes no member.
func TestHeldRootDirectory(t *testing.T) {
	ctx := context.Background()
	src := t.TempDir()
	mk(t, src, "a/1", "b")
	dir, err := os.Open(src)
	if err != nil {
		t.Fatal(err)
	}
	defer dir.Close()
	held := filepath.Join(t.TempDir(), "held")
	if _, err := Run(ctx, Config{Source: SourceConfig{Held: &source.Held{Dir: dir, URI: "file://" + src}}, Output: OutputConfig{Dir: held}}); err != nil {
		t.Fatal(err)
	}
	want, err := localfs.ReadRootFacts(ctx, dir)
	if err != nil || want.Device == nil || want.AllocatedBytes == nil {
		t.Fatalf("root facts %+v, %v", want, err)
	}
	d, err := reader.OpenDir(ctx, held, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	if got := d.Metadata().RootDirectory; got == nil || !reflect.DeepEqual(got.Dev, want.Device) || !reflect.DeepEqual(got.AllocatedBytes, want.AllocatedBytes) {
		t.Fatalf("root_directory %+v, want device %d allocation %d", got, *want.Device, *want.AllocatedBytes)
	}

	byPath := filepath.Join(t.TempDir(), "path")
	if _, err := Run(ctx, Config{Source: SourceConfig{URI: src}, Output: OutputConfig{Dir: byPath}}); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(byPath, dataset.ManifestName)); err != nil || bytes.Contains(b, []byte(`"root_directory"`)) {
		t.Fatalf("a listing by path: %v\n%s", err, b)
	}
}
