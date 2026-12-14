// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package importer

import (
	"context"
	"errors"
	"fmt"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync/atomic"
	"testing"
	"time"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/objfile"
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

// refusing is a destination that refuses every upload, counting them.
type refusing struct {
	objfile.Writer
	calls atomic.Int32
}

func (w *refusing) NewWriter(context.Context, string, objfile.Condition) (objfile.Upload, error) {
	w.calls.Add(1)
	return nil, errors.New("403 Forbidden")
}

// TestUploadStopsAtFirstError: once an upload fails, no other part starts
// uploading, and that failure is the error.
func TestUploadStopsAtFirstError(t *testing.T) {
	w := &refusing{}
	rp, parts := uploadSetup(t, w, 3)
	if _, err := upload(context.Background(), rp, parts, 1); err == nil || !strings.Contains(err.Error(), "403") {
		t.Fatalf("%v", err)
	}
	if n := w.calls.Load(); n != 1 {
		t.Fatalf("%d uploads started after the first failed", n-1)
	}
}

// uploadSetup is n local parts and the RemoteParts that uploads them to w.
func uploadSetup(t *testing.T, w objfile.Writer, n int) (dataset.RemoteParts, []dataset.Part) {
	dir := t.TempDir()
	if err := os.MkdirAll(filepath.Join(dir, dataset.Workspace), 0o755); err != nil {
		t.Fatal(err)
	}
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { root.Close() })
	if err := dataset.PrepareWorkspaceIn(root); err != nil {
		t.Fatal(err)
	}
	alloc, err := dataset.OpenAllocations(root)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { alloc.Close() })
	parts := make([]dataset.Part, n)
	for i := range parts {
		parts[i].Path = filepath.Join(dir, fmt.Sprint(i))
		if err := os.WriteFile(parts[i].Path, []byte("part"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return dataset.RemoteParts{Remote: &dataset.Remote{Writer: w}, Run: "run", Attempt: "a", Alloc: alloc, Stats: &dataset.UploadStats{}}, parts
}

// stalling refuses the upload of part 0 once part 1's upload has started,
// and holds part 1's until its context ends.
type stalling struct {
	objfile.Writer
	started chan struct{}
	aborted atomic.Bool
}

func (w *stalling) NewWriter(ctx context.Context, name string, _ objfile.Condition) (objfile.Upload, error) {
	if strings.HasSuffix(name, dataset.RemotePartName("run", "a", 0)) {
		<-w.started
		return nil, errors.New("403 Forbidden")
	}
	close(w.started)
	return &stalled{ctx: ctx, w: w}, nil
}

type stalled struct {
	ctx context.Context
	w   *stalling
}

func (u *stalled) Write(p []byte) (int, error) {
	<-u.ctx.Done()
	return 0, context.Cause(u.ctx)
}
func (u *stalled) Close() error                     { return errors.New("never completes") }
func (u *stalled) Abort() error                     { u.w.aborted.Store(true); return nil }
func (u *stalled) Receipt() (objfile.Receipt, bool) { return objfile.Receipt{}, false }

// TestUploadAbortsInFlight: when one upload fails, an upload in flight is
// cancelled and aborted, not waited for.
func TestUploadAbortsInFlight(t *testing.T) {
	w := &stalling{started: make(chan struct{})}
	rp, parts := uploadSetup(t, w, 2)
	done := make(chan error, 1)
	go func() {
		_, err := upload(context.Background(), rp, parts, 2)
		done <- err
	}()
	select {
	case err := <-done:
		if err == nil || !strings.Contains(err.Error(), "403") || !w.aborted.Load() {
			t.Fatalf("%v (aborted %t), want the 403 with the other upload aborted", err, w.aborted.Load())
		}
	case <-time.After(10 * time.Second):
		t.Fatal("upload waited for the stalled part")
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
	_, err := Publish(context.Background(), Destination{Out: out}, "swath/s3-objects/v1", func(context.Context, string, string) ([]dataset.Part, dataset.Meta, error) {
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
