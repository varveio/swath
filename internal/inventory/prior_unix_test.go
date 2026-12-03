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

// TestSeedFromStreamedCutFileBounded: a cut file streamed through a pipe,
// named /dev/fd/N as a shell names a process substitution, tells the stat
// nothing of its size, so the 16 MiB budget is enforced while scanning:
// 200,000 valid ascending cuts of about 100 bytes (under the cut-count
// bound, over the byte one) are refused with ErrPrior; a small streamed
// file seeds the run. The pipe is open before the run opens its name, so
// that open waits for no writer (a named FIFO's open waits for one, and on
// macOS a signal during that wait can make it miss a writer that has
// already come and gone).
func TestSeedFromStreamedCutFileBounded(t *testing.T) {
	url := fakeS3(t, 300)
	dir := t.TempDir()
	// stream writes lines cuts into a pipe and returns the name of its read
	// end and wrote, which closes the read end and returns the writer's
	// error.
	stream := func(lines int) (name string, wrote func() error) {
		r, w, err := os.Pipe()
		if err != nil {
			t.Fatal(err)
		}
		// Fd puts r in blocking mode: on macOS the run's open of the name
		// is a dup, sharing r's file description, and its reads must block.
		name = fmt.Sprintf("/dev/fd/%d", r.Fd())
		errc := make(chan error, 1)
		go func() {
			defer w.Close()
			pad := strings.Repeat("x", 88)
			for i := range lines {
				if _, err := fmt.Fprintf(w, "logs/%07d/%s\n", i, pad); err != nil {
					errc <- err
					return
				}
			}
			errc <- nil
		}()
		return name, func() error {
			r.Close()
			return <-errc
		}
	}
	big, wrote := stream(200_000)
	_, err := listS3(t, url, "s3://bkt", filepath.Join(dir, "big.out"), big)
	if werr := wrote(); !errors.Is(werr, syscall.EPIPE) {
		t.Errorf("writing the streamed cut file over 16 MiB: %v, want EPIPE (the run stopped reading at its budget)", werr)
	}
	if !errors.Is(err, ErrPrior) || !strings.Contains(err.Error(), "bytes") {
		t.Fatalf("a streamed cut file over 16 MiB: %v, want ErrPrior naming the byte bound", err)
	}
	small, wrote := stream(3)
	_, err = listS3(t, url, "s3://bkt", filepath.Join(dir, "small.out"), small)
	if werr := wrote(); werr != nil {
		t.Errorf("writing the small streamed cut file: %v", werr)
	}
	if err != nil {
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
