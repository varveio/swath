// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build !windows

package inventory

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"reflect"
	"strings"
	"syscall"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/source"
	"github.com/varveio/swath/internal/source/localfs"
	"github.com/varveio/swath/reader"
)

// TestSeedFromStreamedCutFileBounded: a cut file streamed through a named
// pipe (as a process substitution is) reports size zero to the stat, so
// the 16 MiB budget is enforced while scanning: 200,000 valid ascending
// cuts of about 100 bytes (under the cut-count bound, over the byte one)
// are refused with ErrPrior; a small streamed file seeds the run.
func TestSeedFromStreamedCutFileBounded(t *testing.T) {
	url := fakeS3(t, 300)
	dir := t.TempDir()
	stream := func(name string, lines int) string {
		p := filepath.Join(dir, name)
		if err := syscall.Mkfifo(p, 0o600); err != nil {
			t.Fatal(err)
		}
		go func() {
			f, err := os.OpenFile(p, os.O_WRONLY, 0)
			if err != nil {
				return
			}
			defer f.Close()
			pad := strings.Repeat("x", 88)
			for i := range lines {
				if _, err := fmt.Fprintf(f, "logs/%07d/%s\n", i, pad); err != nil {
					return // the reader stopped at its budget
				}
			}
		}()
		return p
	}
	if _, err := listS3(t, url, "s3://bkt", filepath.Join(dir, "big.out"), stream("big.cuts", 200_000)); !errors.Is(err, ErrPrior) || !strings.Contains(err.Error(), "bytes") {
		t.Fatalf("a streamed cut file over 16 MiB: %v, want ErrPrior naming the byte bound", err)
	}
	if _, err := listS3(t, url, "s3://bkt", filepath.Join(dir, "small.out"), stream("small.cuts", 3)); err != nil {
		t.Fatalf("a small streamed cut file: %v", err)
	}
}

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
