// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh_test

import (
	"bytes"
	"context"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"sync"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/faults"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/reader/listing"
	"github.com/varveio/swath/reader/view"
	"github.com/varveio/swath/refresh"
)

// openCurrentDataset opens ds through reader.OpenDir (which follows CURRENT).
func openCurrentDataset(t *testing.T, ds string) *reader.Dataset {
	t.Helper()
	d, err := reader.OpenDir(context.Background(), ds, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	return d
}

// openCurrentView opens the view.Inventory of ds through reader.OpenDir
// (following CURRENT).
func openCurrentView(t *testing.T, ds string) *view.Inventory {
	t.Helper()
	d := openCurrentDataset(t, ds)
	if err := d.CheckSchema(context.Background()); err != nil {
		t.Fatal(err)
	}
	inv, err := view.Open(d)
	if err != nil {
		t.Fatal(err)
	}
	return inv
}

// currentFixture builds a dataset with an initial snapshot and two later
// snapshots v1 (f/ refreshed) and v2 (p/ refreshed on top of v1).
func currentFixture(t *testing.T) (root, ds, initial, v1, v2 string) {
	t.Helper()
	root = filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds = listTree(t, root)
	initial = initialDigest(t, ds)
	src := openSource(t, root)

	mk(t, root, "f/added-v1")
	v1 = prepare(t, src, ds, initial, "f/").ManifestSHA256

	mk(t, root, "p/added-v2")
	v2 = prepare(t, src, ds, v1, "p/").ManifestSHA256
	return root, ds, initial, v1, v2
}

// TestSetCurrentAndCurrent verifies the happy path: absent CURRENT initially,
// installing CURRENT to v1, advancing CURRENT from v1 to v2, and verifying
// reader.OpenDir follows CURRENT at each step.
func TestSetCurrentAndCurrent(t *testing.T) {
	ctx := context.Background()
	root, ds, initial, v1, v2 := currentFixture(t)

	got, err := refresh.Current(ctx, ds)
	if err != nil {
		t.Fatalf("Current before SetCurrent: %v", err)
	}
	if got != "" {
		t.Fatalf("Current before SetCurrent = %q, want empty", got)
	}
	if got := openCurrentDataset(t, ds).Metadata().Manifest.ManifestSHA256; got != initial {
		t.Fatalf("OpenDir before SetCurrent opened %s, want initial %s", got, initial)
	}

	if err := refresh.SetCurrent(ctx, ds, v1, ""); err != nil {
		t.Fatalf("SetCurrent(v1, \"\"): %v", err)
	}
	got, err = refresh.Current(ctx, ds)
	if err != nil {
		t.Fatalf("Current after v1: %v", err)
	}
	if got != v1 {
		t.Fatalf("Current after v1 = %q, want %q", got, v1)
	}
	d1 := openCurrentDataset(t, ds)
	if m := d1.Metadata(); m.Manifest.ManifestSHA256 != v1 || m.InitialManifestSHA256 == nil || *m.InitialManifestSHA256 != initial || len(m.RefreshedRanges) == 0 {
		t.Fatalf("OpenDir metadata after v1 = %+v, want snapshot %s of %s", m, v1, initial)
	}
	compareReads(t, "OpenDir at v1", reads(t, openCurrentView(t, ds), root), reads(t, openVersion(t, ds, v1), root))

	if err := refresh.SetCurrent(ctx, ds, v2, v1); err != nil {
		t.Fatalf("SetCurrent(v2, v1): %v", err)
	}
	got, err = refresh.Current(ctx, ds)
	if err != nil {
		t.Fatalf("Current after v2: %v", err)
	}
	if got != v2 {
		t.Fatalf("Current after v2 = %q, want %q", got, v2)
	}
	d2 := openCurrentDataset(t, ds)
	if m := d2.Metadata(); m.Manifest.ManifestSHA256 != v2 || m.InitialManifestSHA256 == nil || *m.InitialManifestSHA256 != initial {
		t.Fatalf("OpenDir metadata after v2 = %+v, want snapshot %s of %s", m, v2, initial)
	}
	compareReads(t, "OpenDir at v2", reads(t, openCurrentView(t, ds), root), reads(t, openVersion(t, ds, v2), root))
}

// TestSetCurrentPreconditions verifies SNAPSHOT-6 compare-and-swap rules and
// idempotency.
func TestSetCurrentPreconditions(t *testing.T) {
	ctx := context.Background()
	_, ds, _, v1, v2 := currentFixture(t)

	// Expecting a digest when CURRENT does not exist must fail with ErrCurrentChanged.
	if err := refresh.SetCurrent(ctx, ds, v1, v2); !errors.Is(err, refresh.ErrCurrentChanged) {
		t.Fatalf("SetCurrent expecting digest when absent: %v, want ErrCurrentChanged", err)
	}
	if _, err := os.Lstat(filepath.Join(ds, dataset.CurrentName)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("CURRENT created after failed precondition: %v", err)
	}

	if err := refresh.SetCurrent(ctx, ds, v1, ""); err != nil {
		t.Fatalf("SetCurrent(v1, \"\"): %v", err)
	}

	// Expecting absence when CURRENT exists must fail with ErrCurrentChanged.
	if err := refresh.SetCurrent(ctx, ds, v2, ""); !errors.Is(err, refresh.ErrCurrentChanged) {
		t.Fatalf("SetCurrent expecting absent when present: %v, want ErrCurrentChanged", err)
	}
	// Expecting the wrong digest must fail with ErrCurrentChanged.
	if err := refresh.SetCurrent(ctx, ds, v2, v2); !errors.Is(err, refresh.ErrCurrentChanged) {
		t.Fatalf("SetCurrent with wrong expectedCurrent: %v, want ErrCurrentChanged", err)
	}
	// CURRENT must remain v1.
	if got, err := refresh.Current(ctx, ds); err != nil || got != v1 {
		t.Fatalf("Current after failed CAS = (%q, %v), want (%q, nil)", got, err, v1)
	}

	// Idempotent update to the same digest succeeds.
	if err := refresh.SetCurrent(ctx, ds, v1, v1); err != nil {
		t.Fatalf("idempotent SetCurrent(v1, v1): %v", err)
	}
	if got, err := refresh.Current(ctx, ds); err != nil || got != v1 {
		t.Fatalf("Current after idempotent SetCurrent = (%q, %v), want (%q, nil)", got, err, v1)
	}
}

// TestSetCurrentRollbackToInitial verifies SNAPSHOT-2 + SNAPSHOT-6 rollback
// to manifest.json: manifest.json is durably copied to manifests/<initial>.json,
// CURRENT points to initial, OpenDir reads initial rows, and subsequent CAS
// requires expectedCurrent == initial (not "").
func TestSetCurrentRollbackToInitial(t *testing.T) {
	ctx := context.Background()
	root, ds, initial, v1, v2 := currentFixture(t)
	initialReads := reads(t, openVersion(t, ds, initial), root)
	v2Reads := reads(t, openVersion(t, ds, v2), root)

	if err := refresh.SetCurrent(ctx, ds, v1, ""); err != nil {
		t.Fatal(err)
	}
	if err := refresh.SetCurrent(ctx, ds, v2, v1); err != nil {
		t.Fatal(err)
	}

	// A mismatched rollback must fail with ErrCurrentChanged without
	// installing manifests/<initial>.json.
	copyPath := filepath.Join(ds, "manifests", initial+".json")
	if err := refresh.SetCurrent(ctx, ds, initial, v1); !errors.Is(err, refresh.ErrCurrentChanged) {
		t.Fatalf("rollback with wrong expectedCurrent: %v, want ErrCurrentChanged", err)
	}
	if _, err := os.Lstat(copyPath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("manifests/<initial>.json installed despite mismatched expectedCurrent: %v", err)
	}

	// Roll back from v2 to initial.
	if err := refresh.SetCurrent(ctx, ds, initial, v2); err != nil {
		t.Fatalf("SetCurrent(initial, v2): %v", err)
	}
	wantRaw, err := os.ReadFile(filepath.Join(ds, seekparquet.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	gotRaw, err := os.ReadFile(copyPath)
	if err != nil {
		t.Fatalf("read rollback copy %s: %v", copyPath, err)
	}
	if !bytes.Equal(gotRaw, wantRaw) {
		t.Fatalf("manifests/<initial>.json differs from manifest.json")
	}
	curBytes, err := os.ReadFile(filepath.Join(ds, dataset.CurrentName))
	if err != nil {
		t.Fatal(err)
	}
	if string(curBytes) != initial+"\n" {
		t.Fatalf("CURRENT bytes = %q, want %q", curBytes, initial+"\n")
	}
	if got, err := refresh.Current(ctx, ds); err != nil || got != initial {
		t.Fatalf("Current after rollback = (%q, %v), want (%q, nil)", got, err, initial)
	}
	d := openCurrentDataset(t, ds)
	if m := d.Metadata(); m.Manifest.ManifestSHA256 != initial || m.InitialManifestSHA256 != nil {
		t.Fatalf("OpenDir metadata after rollback = %+v, want initial %s", m, initial)
	}
	compareReads(t, "OpenDir after rollback to initial", reads(t, openCurrentView(t, ds), root), initialReads)

	// After rollback, CURRENT still exists, so expectedCurrent == "" must fail.
	if err := refresh.SetCurrent(ctx, ds, v2, ""); !errors.Is(err, refresh.ErrCurrentChanged) {
		t.Fatalf("SetCurrent(v2, \"\") after rollback: %v, want ErrCurrentChanged", err)
	}
	// Idempotent rollback when manifests/<initial>.json already exists succeeds.
	if err := refresh.SetCurrent(ctx, ds, initial, initial); err != nil {
		t.Fatalf("idempotent SetCurrent(initial, initial): %v", err)
	}
	// Advancing forward from initial to v2 succeeds.
	if err := refresh.SetCurrent(ctx, ds, v2, initial); err != nil {
		t.Fatalf("SetCurrent(v2, initial): %v", err)
	}
	compareReads(t, "OpenDir after advancing from rollback to v2", reads(t, openCurrentView(t, ds), root), v2Reads)
}

// TestSetCurrentRefusals checks argument validation, missing/foreign/tampered
// snapshots, and corrupt or non-regular CURRENT files.
func TestSetCurrentRefusals(t *testing.T) {
	ctx := context.Background()
	_, ds, _, v1, _ := currentFixture(t)

	// Input validation before any I/O.
	if _, err := refresh.Current(ctx, ""); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Errorf("Current(\"\"): %v, want ErrInvalidRequest", err)
	}
	for _, tc := range []struct {
		name, dir, target, expected string
	}{
		{"empty dir", "", v1, ""},
		{"short target", ds, "abc", ""},
		{"uppercase target", ds, strings.ToUpper(v1), ""},
		{"bad expected", ds, v1, "not-a-digest"},
		{"uppercase expected", ds, v1, strings.ToUpper(v1)},
	} {
		if err := refresh.SetCurrent(ctx, tc.dir, tc.target, tc.expected); !errors.Is(err, listing.ErrInvalidRequest) {
			t.Errorf("%s: %v, want ErrInvalidRequest", tc.name, err)
		}
	}

	// Cancelled context.
	cancelled, cancel := context.WithCancel(ctx)
	cancel()
	if _, err := refresh.Current(cancelled, ds); !errors.Is(err, context.Canceled) {
		t.Errorf("Current with cancelled ctx: %v, want context.Canceled", err)
	}
	if err := refresh.SetCurrent(cancelled, ds, v1, ""); !errors.Is(err, context.Canceled) {
		t.Errorf("SetCurrent with cancelled ctx: %v, want context.Canceled", err)
	}

	// Missing snapshot.
	missing := strings.Repeat("0", 64)
	if err := refresh.SetCurrent(ctx, ds, missing, ""); err == nil || !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("missing snapshot: %v, want fs.ErrNotExist", err)
	}
	if _, err := os.Lstat(filepath.Join(ds, dataset.CurrentName)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("CURRENT created for missing snapshot: %v", err)
	}

	// Foreign snapshot: a valid snapshot from another dataset copied into manifests/.
	otherRoot := filepath.Join(t.TempDir(), "other-tree")
	mk(t, otherRoot, baseTree...)
	otherDS := listTree(t, otherRoot)
	otherInit := initialDigest(t, otherDS)
	mk(t, otherRoot, "f/foreign")
	foreign := prepare(t, openSource(t, otherRoot), otherDS, otherInit, "f/").ManifestSHA256
	foreignRaw, err := os.ReadFile(filepath.Join(otherDS, "manifests", foreign+".json"))
	if err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ds, "manifests", foreign+".json"), foreignRaw, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := refresh.SetCurrent(ctx, ds, foreign, ""); err == nil {
		t.Errorf("foreign snapshot: SetCurrent succeeded")
	}
	if _, err := os.Lstat(filepath.Join(ds, dataset.CurrentName)); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("CURRENT created for foreign snapshot: %v", err)
	}

	// Tampered snapshot: alter manifests/<v1>.json bytes without renaming it.
	t.Run("tampered snapshot", func(t *testing.T) {
		_, ds2, _, snap, _ := currentFixture(t)
		p := filepath.Join(ds2, "manifests", snap+".json")
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, append(raw, ' '), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := refresh.SetCurrent(ctx, ds2, snap, ""); err == nil {
			t.Fatal("tampered snapshot: SetCurrent succeeded")
		}
		if _, err := os.Lstat(filepath.Join(ds2, dataset.CurrentName)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("CURRENT created for tampered snapshot: %v", err)
		}
	})

	// Corrupt CURRENT: refused without modifying CURRENT.
	t.Run("corrupt CURRENT", func(t *testing.T) {
		_, ds2, _, snap, _ := currentFixture(t)
		curPath := filepath.Join(ds2, dataset.CurrentName)
		corrupt := []byte("not-a-valid-digest\n")
		if err := os.WriteFile(curPath, corrupt, 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := refresh.Current(ctx, ds2); !errors.Is(err, dataset.ErrInvalidCurrent) {
			t.Fatalf("Current on corrupt CURRENT: %v, want ErrInvalidCurrent", err)
		}
		for _, exp := range []string{"", snap} {
			if err := refresh.SetCurrent(ctx, ds2, snap, exp); !errors.Is(err, dataset.ErrInvalidCurrent) {
				t.Fatalf("SetCurrent(expected=%q) on corrupt CURRENT: %v, want ErrInvalidCurrent", exp, err)
			}
		}
		after, err := os.ReadFile(curPath)
		if err != nil {
			t.Fatal(err)
		}
		if !bytes.Equal(after, corrupt) {
			t.Fatalf("corrupt CURRENT modified: got %q, want %q", after, corrupt)
		}
	})

	// Directory CURRENT: refused with ErrUnsafeLayout without modifying it.
	t.Run("directory CURRENT", func(t *testing.T) {
		_, ds2, _, snap, _ := currentFixture(t)
		curPath := filepath.Join(ds2, dataset.CurrentName)
		if err := os.Mkdir(curPath, 0o755); err != nil {
			t.Fatal(err)
		}
		if _, err := refresh.Current(ctx, ds2); !errors.Is(err, dataset.ErrUnsafeLayout) {
			t.Fatalf("Current on directory CURRENT: %v, want ErrUnsafeLayout", err)
		}
		if err := refresh.SetCurrent(ctx, ds2, snap, ""); !errors.Is(err, dataset.ErrUnsafeLayout) {
			t.Fatalf("SetCurrent on directory CURRENT: %v, want ErrUnsafeLayout", err)
		}
		fi, err := os.Lstat(curPath)
		if err != nil || !fi.IsDir() {
			t.Fatalf("directory CURRENT altered: fi=%v, err=%v", fi, err)
		}
	})

	// Symlink CURRENT: refused with ErrUnsafeLayout without modifying it.
	t.Run("symlink CURRENT", func(t *testing.T) {
		if runtime.GOOS == "windows" {
			t.Skip("symlink creation requires elevated privileges on Windows")
		}
		_, ds2, _, snap, _ := currentFixture(t)
		target := filepath.Join(t.TempDir(), "elsewhere")
		if err := os.WriteFile(target, []byte(snap+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		curPath := filepath.Join(ds2, dataset.CurrentName)
		if err := os.Symlink(target, curPath); err != nil {
			t.Fatal(err)
		}
		if _, err := refresh.Current(ctx, ds2); !errors.Is(err, dataset.ErrUnsafeLayout) {
			t.Fatalf("Current on symlink CURRENT: %v, want ErrUnsafeLayout", err)
		}
		if err := refresh.SetCurrent(ctx, ds2, snap, ""); !errors.Is(err, dataset.ErrUnsafeLayout) {
			t.Fatalf("SetCurrent on symlink CURRENT: %v, want ErrUnsafeLayout", err)
		}
		fi, err := os.Lstat(curPath)
		if err != nil || fi.Mode()&os.ModeSymlink == 0 {
			t.Fatalf("symlink CURRENT altered: fi=%v, err=%v", fi, err)
		}
	})
}

// TestSetCurrentConcurrent races N barrier-synchronized goroutines calling
// SetCurrent(ctx, ds, v_i, "") on distinct snapshots and verifies that
// exactly one succeeds, N-1 fail with ErrCurrentChanged, and Current plus
// reader.OpenDir match the winner.
func TestSetCurrentConcurrent(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	initial := initialDigest(t, ds)
	src := openSource(t, root)

	const n = 8
	snaps := make([]string, n)
	for i := range n {
		mk(t, root, fmt.Sprintf("f/race-%02d", i))
		snaps[i] = prepare(t, src, ds, initial, "f/").ManifestSHA256
	}

	ready := make(chan struct{}, n)
	start := make(chan struct{})
	errs := make([]error, n)
	var wg sync.WaitGroup
	wg.Add(n)
	for i := range n {
		go func(i int) {
			defer wg.Done()
			ready <- struct{}{}
			<-start
			errs[i] = refresh.SetCurrent(ctx, ds, snaps[i], "")
		}(i)
	}
	for range n {
		<-ready
	}
	close(start)
	wg.Wait()

	winner := -1
	changed := 0
	for i, err := range errs {
		switch {
		case err == nil:
			if winner >= 0 {
				t.Fatalf("multiple SetCurrent winners: %d and %d", winner, i)
			}
			winner = i
		case errors.Is(err, refresh.ErrCurrentChanged):
			changed++
		default:
			t.Fatalf("goroutine %d unexpected error: %v", i, err)
		}
	}
	if winner < 0 || changed != n-1 {
		t.Fatalf("winner=%d, changed=%d, want 1 winner and %d ErrCurrentChanged", winner, changed, n-1)
	}

	want := snaps[winner]
	got, err := refresh.Current(ctx, ds)
	if err != nil {
		t.Fatalf("Current after race: %v", err)
	}
	if got != want {
		t.Fatalf("Current = %s, want winner %s", got, want)
	}
	if opened := openCurrentDataset(t, ds).Metadata().Manifest.ManifestSHA256; opened != want {
		t.Fatalf("OpenDir opened %s, want winner %s", opened, want)
	}
	compareReads(t, "OpenDir matches race winner", reads(t, openCurrentView(t, ds), root), reads(t, openVersion(t, ds, want), root))
}

// TestSetCurrentAndPruneDoNotMarkUnrelatedDir verifies Finding #3:
// calling SetCurrent or Prune on an unrelated directory (or one with a
// non-Swath manifest.json) must fail without creating .swath/ or
// .swath/lock, so dataset.Usable still reports ErrNotDataset.
func TestSetCurrentAndPruneDoNotMarkUnrelatedDir(t *testing.T) {
	ctx := context.Background()
	fakeDigest := strings.Repeat("a", 64)

	t.Run("unrelated directory", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "data", "unrelated.txt"), []byte("important"), 0o644); err != nil {
			t.Fatal(err)
		}

		if err := refresh.SetCurrent(ctx, dir, fakeDigest, ""); err == nil {
			t.Fatal("SetCurrent on unrelated dir succeeded")
		}
		if _, err := os.Lstat(filepath.Join(dir, dataset.Workspace)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf(".swath created by failed SetCurrent: %v", err)
		}

		if err := refresh.Prune(ctx, dir, nil); err == nil {
			t.Fatal("Prune on unrelated dir succeeded")
		}
		if _, err := os.Lstat(filepath.Join(dir, dataset.Workspace)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf(".swath created by failed Prune: %v", err)
		}

		if _, err := dataset.Usable(dir, "", string(reader.LocalV1), true); !errors.Is(err, dataset.ErrNotDataset) {
			t.Fatalf("dataset.Usable after failed SetCurrent/Prune = %v, want ErrNotDataset", err)
		}
	})

	t.Run("non-swath manifest", func(t *testing.T) {
		_, ds, _, _, _ := currentFixture(t)
		raw, err := os.ReadFile(filepath.Join(ds, seekparquet.ManifestName))
		if err != nil {
			t.Fatal(err)
		}
		m, err := seekparquet.ParseManifest(raw, seekparquet.Limits{})
		if err != nil {
			t.Fatal(err)
		}
		m.Extensions = nil
		stripped, err := seekparquet.MarshalManifest(m)
		if err != nil {
			t.Fatal(err)
		}

		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, seekparquet.ManifestName), stripped, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := refresh.SetCurrent(ctx, dir, digest(stripped), ""); err == nil {
			t.Fatal("SetCurrent on non-swath manifest succeeded")
		}
		if _, err := os.Lstat(filepath.Join(dir, dataset.Workspace)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf(".swath created by failed SetCurrent on non-swath manifest: %v", err)
		}
		if err := refresh.Prune(ctx, dir, nil); err == nil {
			t.Fatal("Prune on non-swath manifest succeeded")
		}
		if _, err := os.Lstat(filepath.Join(dir, dataset.Workspace)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf(".swath created by failed Prune on non-swath manifest: %v", err)
		}
	})
}

// TestSetCurrentRefusesMissingPart verifies SNAPSHOT-5 (Finding #2):
// SetCurrent refuses to install CURRENT when any part referenced by the
// target snapshot is missing or does not match the manifest's byte length.
func TestSetCurrentRefusesMissingPart(t *testing.T) {
	ctx := context.Background()

	t.Run("missing patch part", func(t *testing.T) {
		_, ds, _, v1, _ := currentFixture(t)
		parts := refreshPartsOf(t, ds, v1)
		if len(parts) == 0 {
			t.Fatal("v1 has no patch parts")
		}
		if err := os.Remove(filepath.Join(ds, filepath.FromSlash(parts[0]))); err != nil {
			t.Fatal(err)
		}
		if err := refresh.SetCurrent(ctx, ds, v1, ""); err == nil {
			t.Fatal("SetCurrent succeeded with missing patch part")
		}
		if _, err := os.Lstat(filepath.Join(ds, dataset.CurrentName)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("CURRENT created despite missing patch part: %v", err)
		}
	})

	t.Run("truncated patch part", func(t *testing.T) {
		_, ds, _, v1, _ := currentFixture(t)
		parts := refreshPartsOf(t, ds, v1)
		if len(parts) == 0 {
			t.Fatal("v1 has no patch parts")
		}
		if err := os.WriteFile(filepath.Join(ds, filepath.FromSlash(parts[0])), []byte("short"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := refresh.SetCurrent(ctx, ds, v1, ""); err == nil {
			t.Fatal("SetCurrent succeeded with truncated patch part")
		}
		if _, err := os.Lstat(filepath.Join(ds, dataset.CurrentName)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("CURRENT created despite truncated patch part: %v", err)
		}
	})

	// A part the current snapshot names is not synced again, but it is
	// still checked: one removed or truncated since is noticed.
	for _, damage := range []string{"missing", "truncated"} {
		t.Run(damage+" part of the current snapshot", func(t *testing.T) {
			_, ds, _, v1, v2 := currentFixture(t)
			if err := refresh.SetCurrent(ctx, ds, v1, ""); err != nil {
				t.Fatal(err)
			}
			kept := map[string]bool{}
			for _, p := range refreshPartsOf(t, ds, v2) {
				kept[p] = true
			}
			v1Parts := refreshPartsOf(t, ds, v1)
			i := slices.IndexFunc(v1Parts, func(p string) bool { return kept[p] })
			if i < 0 {
				t.Fatal("v2 names no patch part of v1")
			}
			part := filepath.Join(ds, filepath.FromSlash(v1Parts[i]))
			if damage == "missing" {
				if err := os.Remove(part); err != nil {
					t.Fatal(err)
				}
			} else if err := os.WriteFile(part, []byte("short"), 0o644); err != nil {
				t.Fatal(err)
			}
			if err := refresh.SetCurrent(ctx, ds, v2, v1); err == nil {
				t.Fatalf("SetCurrent succeeded with a %s part v1 names", damage)
			}
			if got, err := refresh.Current(ctx, ds); err != nil || got != v1 {
				t.Fatalf("Current after the refused SetCurrent = (%q, %v), want (%q, nil)", got, err, v1)
			}
		})
	}

	t.Run("missing initial part on rollback", func(t *testing.T) {
		_, ds, initial, _, _ := currentFixture(t)
		parts := openDataset(t, ds, initial).Metadata().Manifest.Files()
		if len(parts) == 0 {
			t.Fatal("initial has no parts")
		}
		if err := os.Remove(filepath.Join(ds, filepath.FromSlash(parts[0].Path))); err != nil {
			t.Fatal(err)
		}
		if err := refresh.SetCurrent(ctx, ds, initial, ""); err == nil {
			t.Fatal("SetCurrent succeeded with missing initial part")
		}
		if _, err := os.Lstat(filepath.Join(ds, dataset.CurrentName)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("CURRENT created despite missing initial part: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(ds, "manifests", initial+".json")); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("rollback manifest copy installed despite missing initial part: %v", err)
		}
	})
}

// TestSetCurrentRefusesUnsyncedManifest verifies SNAPSHOT-5 (Finding #2):
// SetCurrent establishes durability of newly added patch parts and the
// target manifest before updating CURRENT; a sync failure on either
// refuses the transition without writing CURRENT.
func TestSetCurrentRefusesUnsyncedManifest(t *testing.T) {
	ctx := context.Background()

	t.Run("manifest sync failure", func(t *testing.T) {
		_, ds, _, v1, _ := currentFixture(t)
		injected := errors.New("injected manifest sync failure")
		restore := faults.SetIO(func(op, name string, _ []byte) (int, error) {
			if op == "sync" && strings.HasSuffix(name, v1+".json") {
				return 0, injected
			}
			return 0, nil
		})
		defer restore()

		if err := refresh.SetCurrent(ctx, ds, v1, ""); !errors.Is(err, injected) {
			t.Fatalf("SetCurrent with manifest sync fault = %v, want %v", err, injected)
		}
		if _, err := os.Lstat(filepath.Join(ds, dataset.CurrentName)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("CURRENT created despite manifest sync failure: %v", err)
		}
	})

	t.Run("patch part sync failure", func(t *testing.T) {
		_, ds, _, v1, _ := currentFixture(t)
		injected := errors.New("injected patch part sync failure")
		restore := faults.SetIO(func(op, name string, _ []byte) (int, error) {
			if op == "sync" && strings.HasSuffix(name, ".parquet") {
				return 0, injected
			}
			return 0, nil
		})
		defer restore()

		if err := refresh.SetCurrent(ctx, ds, v1, ""); !errors.Is(err, injected) {
			t.Fatalf("SetCurrent with patch part sync fault = %v, want %v", err, injected)
		}
		if _, err := os.Lstat(filepath.Join(ds, dataset.CurrentName)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("CURRENT created despite patch part sync failure: %v", err)
		}
	})
}

// TestSetCurrentRefusesForbiddenPartPaths verifies SNAPSHOT-1 (Finding #9):
// SetCurrent refuses to adopt or roll back to a dataset whose initial or
// target manifest names a part at manifest.json, CURRENT, or under
// manifests/.
func TestSetCurrentRefusesForbiddenPartPaths(t *testing.T) {
	ctx := context.Background()

	rewritePartPath := func(t *testing.T, ds, manifestRel, newPartPath string) string {
		t.Helper()
		full := filepath.Join(ds, filepath.FromSlash(manifestRel))
		raw, err := os.ReadFile(full)
		if err != nil {
			t.Fatal(err)
		}
		m, err := seekparquet.ParseManifest(raw, seekparquet.Limits{})
		if err != nil {
			t.Fatal(err)
		}
		old := m.Parts[0].File.Path
		dst := filepath.Join(ds, filepath.FromSlash(newPartPath))
		if err := os.MkdirAll(filepath.Dir(dst), 0o755); err != nil {
			t.Fatal(err)
		}
		partBytes, err := os.ReadFile(filepath.Join(ds, filepath.FromSlash(old)))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(dst, partBytes, 0o644); err != nil {
			t.Fatal(err)
		}
		for i := range m.Parts {
			if m.Parts[i].File.Path == old {
				m.Parts[i].File.Path = newPartPath
			}
		}
		out, err := seekparquet.MarshalManifest(m)
		if err != nil {
			t.Fatal(err)
		}
		if manifestRel == seekparquet.ManifestName {
			if err := os.WriteFile(full, out, 0o644); err != nil {
				t.Fatal(err)
			}
			return digest(out)
		}
		d := digest(out)
		if err := os.WriteFile(filepath.Join(ds, "manifests", d+".json"), out, 0o644); err != nil {
			t.Fatal(err)
		}
		return d
	}

	t.Run("initial manifest names part under manifests/", func(t *testing.T) {
		root := filepath.Join(t.TempDir(), "tree")
		mk(t, root, baseTree...)
		ds := listTree(t, root)
		initDigest := rewritePartPath(t, ds, seekparquet.ManifestName, "manifests/part.parquet")

		if err := refresh.SetCurrent(ctx, ds, initDigest, ""); !errors.Is(err, refresh.ErrIncompatibleDataset) {
			t.Fatalf("SetCurrent rollback with manifests/ part = %v, want ErrIncompatibleDataset", err)
		}
		if _, err := os.Lstat(filepath.Join(ds, dataset.CurrentName)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("CURRENT created despite forbidden part path: %v", err)
		}
		if _, err := os.Lstat(filepath.Join(ds, "manifests", initDigest+".json")); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("rollback manifest copy installed despite forbidden part path: %v", err)
		}
	})

	t.Run("later snapshot names part under manifests/", func(t *testing.T) {
		_, ds, _, v1, _ := currentFixture(t)
		badSnap := rewritePartPath(t, ds, "manifests/"+v1+".json", "manifests/sneaky.parquet")

		if err := refresh.SetCurrent(ctx, ds, badSnap, ""); !errors.Is(err, refresh.ErrIncompatibleDataset) {
			t.Fatalf("SetCurrent forward adoption with manifests/ part = %v, want ErrIncompatibleDataset", err)
		}
		if _, err := os.Lstat(filepath.Join(ds, dataset.CurrentName)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("CURRENT created despite forbidden part path: %v", err)
		}
	})

	t.Run("later snapshot names forbidden reserved path or case alias", func(t *testing.T) {
		for _, badPath := range []string{
			dataset.CurrentName,
			"current",
			"Current",
			dataset.ManifestName,
			"MANIFEST.JSON",
			"MANIFESTS",
			"MANIFESTS/part.parquet",
			"Manifests/a/b.parquet",
		} {
			t.Run(badPath, func(t *testing.T) {
				_, ds, _, v1, _ := currentFixture(t)
				// Rewrite the manifest without creating reserved root files on
				// disk (safe on case-insensitive filesystems); the path check
				// must reject every forbidden path and case alias with
				// ErrIncompatibleDataset before part verification.
				raw, err := os.ReadFile(filepath.Join(ds, "manifests", v1+".json"))
				if err != nil {
					t.Fatal(err)
				}
				m, err := seekparquet.ParseManifest(raw, seekparquet.Limits{})
				if err != nil {
					t.Fatal(err)
				}
				old := m.Parts[0].File.Path
				for i := range m.Parts {
					if m.Parts[i].File.Path == old {
						m.Parts[i].File.Path = badPath
					}
				}
				out, err := seekparquet.MarshalManifest(m)
				if err != nil {
					t.Fatal(err)
				}
				badSnap := digest(out)
				if err := os.WriteFile(filepath.Join(ds, "manifests", badSnap+".json"), out, 0o644); err != nil {
					t.Fatal(err)
				}
				if err := refresh.SetCurrent(ctx, ds, badSnap, ""); !errors.Is(err, refresh.ErrIncompatibleDataset) {
					t.Fatalf("SetCurrent with part path %q = %v, want ErrIncompatibleDataset", badPath, err)
				}
				if _, err := os.Lstat(filepath.Join(ds, dataset.CurrentName)); !errors.Is(err, fs.ErrNotExist) {
					t.Fatalf("CURRENT created despite forbidden part path %q: %v", badPath, err)
				}
			})
		}
	})

	t.Run("later snapshot names existing MANIFESTS/part.parquet on disk", func(t *testing.T) {
		_, ds, _, v1, _ := currentFixture(t)
		badSnap := rewritePartPath(t, ds, "manifests/"+v1+".json", "MANIFESTS/part.parquet")

		if err := refresh.SetCurrent(ctx, ds, badSnap, ""); !errors.Is(err, refresh.ErrIncompatibleDataset) {
			t.Fatalf("SetCurrent with MANIFESTS/part.parquet = %v, want ErrIncompatibleDataset", err)
		}
		if _, err := os.Lstat(filepath.Join(ds, dataset.CurrentName)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("CURRENT created despite forbidden part path: %v", err)
		}
	})
}

// TestSetCurrentStaleCASAfterPruneReturnsErrCurrentChanged verifies
// Finding #10a: when v1 and v2 are prepared from initial, v1 is published,
// and Prune removes v2, a stale SetCurrent(v2, "") or SetCurrent(v2, initial)
// returns ErrCurrentChanged rather than fs.ErrNotExist / missing_manifest.
func TestSetCurrentStaleCASAfterPruneReturnsErrCurrentChanged(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	initial := initialDigest(t, ds)
	src := openSource(t, root)

	mk(t, root, "f/v1")
	v1 := prepare(t, src, ds, initial, "f/").ManifestSHA256
	mk(t, root, "p/v2")
	v2 := prepare(t, src, ds, initial, "p/").ManifestSHA256

	if err := refresh.SetCurrent(ctx, ds, v1, ""); err != nil {
		t.Fatal(err)
	}
	if err := refresh.Prune(ctx, ds, nil); err != nil {
		t.Fatal(err)
	}
	// Confirm v2's manifest is actually gone.
	if _, err := os.Lstat(filepath.Join(ds, "manifests", v2+".json")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("v2 still present after Prune: %v", err)
	}

	for _, exp := range []string{"", initial} {
		err := refresh.SetCurrent(ctx, ds, v2, exp)
		if !errors.Is(err, refresh.ErrCurrentChanged) {
			t.Fatalf("stale SetCurrent(v2, %q) after Prune = %v, want ErrCurrentChanged", exp, err)
		}
		if errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("stale SetCurrent(v2, %q) returned fs.ErrNotExist: %v", exp, err)
		}
	}
}

// TestCurrentConcurrentWithSetCurrent verifies Finding #8: racing
// refresh.Current against repeated SetCurrent atomic replacements never
// observes absence, ErrInvalidCurrent, or ErrUnsafeLayout — only valid
// digests from the published sequence.
func TestCurrentConcurrentWithSetCurrent(t *testing.T) {
	ctx := context.Background()
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	initial := initialDigest(t, ds)
	src := openSource(t, root)

	const numSnaps = 4
	snaps := make([]string, numSnaps)
	valid := map[string]bool{}
	for i := range numSnaps {
		mk(t, root, fmt.Sprintf("f/cur-race-%02d", i))
		snaps[i] = prepare(t, src, ds, initial, "f/").ManifestSHA256
		valid[snaps[i]] = true
	}
	if err := refresh.SetCurrent(ctx, ds, snaps[0], ""); err != nil {
		t.Fatal(err)
	}

	const readers = 4
	const transitions = 24
	ready := make(chan struct{}, readers+1)
	start := make(chan struct{})
	done := make(chan struct{})
	errCh := make(chan error, readers+1)
	var wg sync.WaitGroup

	wg.Add(1)
	go func() {
		defer wg.Done()
		defer close(done)
		ready <- struct{}{}
		<-start
		cur := snaps[0]
		for i := range transitions {
			next := snaps[(i+1)%numSnaps]
			if err := refresh.SetCurrent(ctx, ds, next, cur); err != nil {
				errCh <- fmt.Errorf("SetCurrent step %d: %w", i, err)
				return
			}
			cur = next
		}
	}()

	for r := range readers {
		wg.Add(1)
		go func(id int) {
			defer wg.Done()
			ready <- struct{}{}
			<-start
			for {
				select {
				case <-done:
					return
				default:
				}
				got, err := refresh.Current(ctx, ds)
				if err != nil {
					errCh <- fmt.Errorf("reader %d Current error: %w", id, err)
					return
				}
				if !valid[got] {
					errCh <- fmt.Errorf("reader %d Current = %q, not in valid snapshot set", id, got)
					return
				}
			}
		}(r)
	}

	for range readers + 1 {
		<-ready
	}
	close(start)
	wg.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatal(err)
	}
}

// TestSetCurrentSyncsOnlyNewParts sets CURRENT after each of 40 versions,
// each refreshing a directory of its own so that every version still names
// the patch parts before it, and checks that each call syncs exactly the
// parts new to its version, not a set growing with the version count.
func TestSetCurrentSyncsOnlyNewParts(t *testing.T) {
	ctx := context.Background()
	const versions = 40
	root := filepath.Join(t.TempDir(), "tree")
	for i := range versions {
		mk(t, root, fmt.Sprintf("d%02d/x", i))
	}
	ds := listTree(t, root)
	src := openSource(t, root)

	var synced []string
	restore := faults.SetIO(func(op, name string, _ []byte) (int, error) {
		if op == "sync" && strings.HasSuffix(name, ".parquet") {
			synced = append(synced, filepath.Base(name))
		}
		return 0, nil
	})
	defer restore()

	cur, base, total := "", initialDigest(t, ds), 0
	named := map[string]bool{}
	for i := range versions {
		dir := fmt.Sprintf("d%02d/", i)
		mk(t, root, dir+"y")
		next := prepare(t, src, ds, base, dir).ManifestSHA256
		var added []string
		parts := refreshPartsOf(t, ds, next)
		for _, p := range parts {
			if !named[p] {
				added = append(added, path.Base(p))
			}
		}
		synced = nil
		if err := refresh.SetCurrent(ctx, ds, next, cur); err != nil {
			t.Fatalf("version %d: SetCurrent: %v", i+1, err)
		}
		slices.Sort(added)
		slices.Sort(synced)
		if !slices.Equal(synced, added) {
			t.Fatalf("version %d of %d parts: SetCurrent synced %d parts %v, want the %d new to it %v", i+1, len(parts), len(synced), synced, len(added), added)
		}
		total += len(synced)
		named = map[string]bool{}
		for _, p := range parts {
			named[p] = true
		}
		cur, base = next, next
	}
	t.Logf("%d versions: SetCurrent opened %d part files, the last version naming %d patch parts", versions, total, len(named))
}

// TestClearCurrent removes CURRENT when it names the snapshot expected or
// is malformed, which SetCurrent refuses to replace, and leaves one that
// names another snapshot or is not a regular file.
func TestClearCurrent(t *testing.T) {
	ctx := context.Background()
	_, ds, initial, v1, v2 := currentFixture(t)
	currentPath := filepath.Join(ds, dataset.CurrentName)

	if err := refresh.ClearCurrent(ctx, ds, "v1"); !errors.Is(err, listing.ErrInvalidRequest) {
		t.Fatalf("ClearCurrent with a malformed digest = %v, want ErrInvalidRequest", err)
	}
	if err := refresh.ClearCurrent(ctx, ds, v1); err != nil {
		t.Fatalf("ClearCurrent without CURRENT = %v, want nil", err)
	}
	if err := refresh.SetCurrent(ctx, ds, v1, ""); err != nil {
		t.Fatal(err)
	}
	for _, expected := range []string{"", v2} {
		if err := refresh.ClearCurrent(ctx, ds, expected); !errors.Is(err, refresh.ErrCurrentChanged) {
			t.Fatalf("ClearCurrent(%q) with CURRENT at v1 = %v, want ErrCurrentChanged", expected, err)
		}
		if got, err := refresh.Current(ctx, ds); err != nil || got != v1 {
			t.Fatalf("Current after a refused ClearCurrent = (%q, %v), want (%q, nil)", got, err, v1)
		}
	}
	if err := refresh.ClearCurrent(ctx, ds, v1); err != nil {
		t.Fatalf("ClearCurrent(v1): %v", err)
	}
	if _, err := os.Lstat(currentPath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("CURRENT after ClearCurrent: %v, want it absent", err)
	}
	if got := openCurrentDataset(t, ds).Metadata().Manifest.ManifestSHA256; got != initial {
		t.Fatalf("OpenDir after ClearCurrent opened %s, want initial %s", got, initial)
	}
	if _, err := os.Lstat(filepath.Join(ds, "manifests", v1+".json")); err != nil {
		t.Fatalf("ClearCurrent removed v1's manifest: %v", err)
	}

	malformed := []byte("not a snapshot\n")
	if err := os.WriteFile(currentPath, malformed, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := refresh.SetCurrent(ctx, ds, v2, ""); !errors.Is(err, dataset.ErrInvalidCurrent) {
		t.Fatalf("SetCurrent over a malformed CURRENT = %v, want ErrInvalidCurrent", err)
	}
	if b, err := os.ReadFile(currentPath); err != nil || !bytes.Equal(b, malformed) {
		t.Fatalf("CURRENT after the refused SetCurrent = (%q, %v), want %q", b, err, malformed)
	}
	if err := refresh.ClearCurrent(ctx, ds, v1); err != nil {
		t.Fatalf("ClearCurrent of a malformed CURRENT: %v", err)
	}
	if _, err := os.Lstat(currentPath); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("malformed CURRENT after ClearCurrent: %v, want it absent", err)
	}
	if err := refresh.SetCurrent(ctx, ds, v2, ""); err != nil {
		t.Fatalf("SetCurrent after clearing a malformed CURRENT: %v", err)
	}

	if err := os.Remove(currentPath); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(currentPath, 0o755); err != nil {
		t.Fatal(err)
	}
	if err := refresh.ClearCurrent(ctx, ds, ""); !errors.Is(err, dataset.ErrUnsafeLayout) {
		t.Fatalf("ClearCurrent of a directory CURRENT = %v, want ErrUnsafeLayout", err)
	}
	if fi, err := os.Lstat(currentPath); err != nil || !fi.IsDir() {
		t.Fatalf("directory CURRENT after a refused ClearCurrent: %v", err)
	}

	if err := os.Remove(currentPath); err != nil {
		t.Fatal(err)
	}
	bindSocketOrSkip(t, currentPath)
	if err := refresh.SetCurrent(ctx, ds, v2, ""); !errors.Is(err, dataset.ErrUnsafeLayout) {
		t.Fatalf("SetCurrent over a socket CURRENT = %v, want ErrUnsafeLayout", err)
	}
	if err := refresh.ClearCurrent(ctx, ds, ""); !errors.Is(err, dataset.ErrUnsafeLayout) {
		t.Fatalf("ClearCurrent of a socket CURRENT = %v, want ErrUnsafeLayout", err)
	}
	if fi, err := os.Lstat(currentPath); err != nil || fi.Mode().Type() != fs.ModeSocket {
		t.Fatalf("socket CURRENT after a refused ClearCurrent: %v", err)
	}
}
