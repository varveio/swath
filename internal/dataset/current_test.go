// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package dataset

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"sync"
	"sync/atomic"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/faults"
)

func testDigest(seed string) string {
	sum := sha256.Sum256([]byte(seed))
	return hex.EncodeToString(sum[:])
}

func TestReadCurrent(t *testing.T) {
	d1 := testDigest("snap-1")

	t.Run("absent", func(t *testing.T) {
		dir := t.TempDir()
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()

		got, exists, err := d.ReadCurrent()
		if err != nil || exists || got != "" {
			t.Fatalf("ReadCurrent() = (%q, %v, %v), want (\"\", false, nil)", got, exists, err)
		}
	})

	t.Run("valid", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, CurrentName), []byte(d1+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()

		got, exists, err := d.ReadCurrent()
		if err != nil || !exists || got != d1 {
			t.Fatalf("ReadCurrent() = (%q, %v, %v), want (%q, true, nil)", got, exists, err, d1)
		}
	})

	malformed := map[string]string{
		"empty":         "",
		"63_chars":      d1[:63] + "\n",
		"65_chars":      d1 + "a\n",
		"uppercase":     strings.ToUpper(d1) + "\n",
		"mixed_case":    "A" + d1[1:] + "\n",
		"non_hex":       strings.Repeat("g", 64) + "\n",
		"no_lf":         d1,
		"crlf":          d1 + "\r\n",
		"extra_byte":    d1 + "\n\n",
		"trailing_char": d1 + "\nx",
		"wrong_ending":  d1 + " ",
		"large":         d1 + "\n" + strings.Repeat("0", 1024),
	}
	for name, content := range malformed {
		t.Run("malformed/"+name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.WriteFile(filepath.Join(dir, CurrentName), []byte(content), 0o644); err != nil {
				t.Fatal(err)
			}
			d, err := OpenDir(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer d.Close()

			got, exists, err := d.ReadCurrent()
			if !errors.Is(err, ErrInvalidCurrent) || !exists || got != "" {
				t.Fatalf("ReadCurrent() = (%q, %v, %v), want (\"\", true, ErrInvalidCurrent)", got, exists, err)
			}
		})
	}

	t.Run("directory", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, CurrentName), 0o755); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()

		got, exists, err := d.ReadCurrent()
		if !errors.Is(err, ErrUnsafeLayout) || !exists || got != "" {
			t.Fatalf("ReadCurrent() = (%q, %v, %v), want (\"\", true, ErrUnsafeLayout)", got, exists, err)
		}
	})

	t.Run("symlink", func(t *testing.T) {
		dir := t.TempDir()
		target := filepath.Join(dir, "real-current")
		if err := os.WriteFile(target, []byte(d1+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("real-current", filepath.Join(dir, CurrentName)); err != nil {
			t.Skipf("creating symbolic links needs privilege on this host: %v", err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()

		got, exists, err := d.ReadCurrent()
		if !errors.Is(err, ErrUnsafeLayout) || !exists || got != "" {
			t.Fatalf("ReadCurrent() = (%q, %v, %v), want (\"\", true, ErrUnsafeLayout)", got, exists, err)
		}
	})
}

func TestDirSourceOpenCurrentNotRegular(t *testing.T) {
	ctx := context.Background()
	validManifest := fmt.Sprintf(`{"format":%q,"format_version":%d,"draft_revision":%d,"key_column":"key","parts":[]}`,
		seekparquet.Format, seekparquet.FormatVersion, seekparquet.DraftRevision)

	t.Run("directory", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, ManifestName), []byte(validManifest), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(filepath.Join(dir, CurrentName), 0o755); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()

		f, err := d.Source().Open(ctx, CurrentName)
		if err == nil {
			f.Close()
			t.Fatal("Source().Open(CURRENT dir) succeeded")
		}
		if errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Source().Open(CURRENT dir) wrapped fs.ErrNotExist: %v", err)
		}
		if !errors.Is(err, ErrUnsafeLayout) {
			t.Fatalf("Source().Open(CURRENT dir) = %v, want ErrUnsafeLayout", err)
		}

		// OpenDataset must NOT fall back to manifest.json when CURRENT is a directory.
		ds, err := seekparquet.OpenDataset(ctx, d.Source(), seekparquet.OpenOptions{})
		if err == nil {
			ds.Close()
			t.Fatal("OpenDataset fell back to manifest.json when CURRENT is a directory")
		}
	})

	t.Run("symlink", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, ManifestName), []byte(validManifest), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, "target"), []byte(testDigest("s")+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("target", filepath.Join(dir, CurrentName)); err != nil {
			t.Skipf("creating symbolic links needs privilege on this host: %v", err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()

		f, err := d.Source().Open(ctx, CurrentName)
		if err == nil {
			f.Close()
			t.Fatal("Source().Open(CURRENT symlink) succeeded")
		}
		if errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("Source().Open(CURRENT symlink) wrapped fs.ErrNotExist: %v", err)
		}
		if !errors.Is(err, ErrUnsafeLayout) {
			t.Fatalf("Source().Open(CURRENT symlink) = %v, want ErrUnsafeLayout", err)
		}

		ds, err := seekparquet.OpenDataset(ctx, d.Source(), seekparquet.OpenOptions{})
		if err == nil {
			ds.Close()
			t.Fatal("OpenDataset fell back to manifest.json when CURRENT is a symlink")
		}
	})

	t.Run("other_non_regular_still_not_exist", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, ManifestName), 0o755); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()

		if f, err := d.Source().Open(ctx, ManifestName); !errors.Is(err, fs.ErrNotExist) {
			if f != nil {
				f.Close()
			}
			t.Fatalf("Source().Open(manifest.json dir) = %v, want fs.ErrNotExist", err)
		}
	})
}

func TestReplaceCurrent(t *testing.T) {
	ctx := context.Background()
	d1 := testDigest("snap-1")
	d2 := testDigest("snap-2")
	d3 := testDigest("snap-3")

	assertNoCurrentTemps := func(t *testing.T, dir string) {
		t.Helper()
		ents, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range ents {
			if TempOf(CurrentName, e.Name()) {
				t.Fatalf("leftover temp file %q in %s", e.Name(), dir)
			}
		}
	}

	t.Run("lifecycle", func(t *testing.T) {
		dir := t.TempDir()
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		lk, err := d.Lock(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer lk.Release()

		// Expect D1 when absent -> ErrCurrentMismatch.
		if err := lk.ReplaceCurrent(d2, d1); !errors.Is(err, ErrCurrentMismatch) {
			t.Fatalf("ReplaceCurrent(d2, d1) on absent = %v, want ErrCurrentMismatch", err)
		}
		if _, err := os.Lstat(filepath.Join(dir, CurrentName)); !errors.Is(err, fs.ErrNotExist) {
			t.Fatalf("CURRENT should still be absent: %v", err)
		}

		// Expect absent -> installs exact 65 bytes.
		if err := lk.ReplaceCurrent(d1, ""); err != nil {
			t.Fatalf("ReplaceCurrent(d1, \"\") = %v", err)
		}
		raw, err := os.ReadFile(filepath.Join(dir, CurrentName))
		if err != nil {
			t.Fatal(err)
		}
		if len(raw) != 65 || string(raw) != d1+"\n" {
			t.Fatalf("CURRENT bytes = %q (len %d), want %q (len 65)", raw, len(raw), d1+"\n")
		}
		assertNoCurrentTemps(t, dir)

		// Expect absent when already exists -> ErrCurrentMismatch; CURRENT unchanged.
		if err := lk.ReplaceCurrent(d2, ""); !errors.Is(err, ErrCurrentMismatch) {
			t.Fatalf("ReplaceCurrent(d2, \"\") when exists = %v, want ErrCurrentMismatch", err)
		}
		if got, exists, err := d.ReadCurrent(); err != nil || !exists || got != d1 {
			t.Fatalf("CURRENT changed to (%q, %v, %v)", got, exists, err)
		}

		// Expect wrong digest -> ErrCurrentMismatch; CURRENT unchanged.
		if err := lk.ReplaceCurrent(d3, d2); !errors.Is(err, ErrCurrentMismatch) {
			t.Fatalf("ReplaceCurrent(d3, d2) = %v, want ErrCurrentMismatch", err)
		}
		if got, exists, err := d.ReadCurrent(); err != nil || !exists || got != d1 {
			t.Fatalf("CURRENT changed to (%q, %v, %v)", got, exists, err)
		}

		// Expect D1 -> D2 succeeds.
		if err := lk.ReplaceCurrent(d2, d1); err != nil {
			t.Fatalf("ReplaceCurrent(d2, d1) = %v", err)
		}
		raw, err = os.ReadFile(filepath.Join(dir, CurrentName))
		if err != nil {
			t.Fatal(err)
		}
		if len(raw) != 65 || string(raw) != d2+"\n" {
			t.Fatalf("CURRENT bytes = %q, want %q", raw, d2+"\n")
		}
		assertNoCurrentTemps(t, dir)

		// Idempotent move (expected == digest) succeeds.
		if err := lk.ReplaceCurrent(d2, d2); err != nil {
			t.Fatalf("ReplaceCurrent(d2, d2) = %v", err)
		}
		if got, exists, err := d.ReadCurrent(); err != nil || !exists || got != d2 {
			t.Fatalf("after idempotent move: (%q, %v, %v)", got, exists, err)
		}
		assertNoCurrentTemps(t, dir)

		// Bad target / expected arguments refused without modifying CURRENT.
		if err := lk.ReplaceCurrent("not-a-digest", d2); err == nil {
			t.Fatal("ReplaceCurrent accepted invalid target digest")
		}
		if err := lk.ReplaceCurrent(d3, "not-a-digest"); err == nil {
			t.Fatal("ReplaceCurrent accepted invalid expected digest")
		}
		if got, _, _ := d.ReadCurrent(); got != d2 {
			t.Fatalf("CURRENT changed after bad args: %q", got)
		}

		// Released lock refuses operations.
		if err := lk.Release(); err != nil {
			t.Fatal(err)
		}
		if err := lk.Release(); err != nil {
			t.Fatalf("second Release failed: %v", err)
		}
		if err := lk.ReplaceCurrent(d3, d2); err == nil {
			t.Fatal("ReplaceCurrent succeeded after Release")
		}
		if err := lk.CleanCurrentTemps(nil); err == nil {
			t.Fatal("CleanCurrentTemps succeeded after Release")
		}
	})

	t.Run("refuses_corrupt_without_modifying", func(t *testing.T) {
		dir := t.TempDir()
		corrupt := "corrupt-bytes\n"
		if err := os.WriteFile(filepath.Join(dir, CurrentName), []byte(corrupt), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		lk, err := d.Lock(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer lk.Release()

		for _, exp := range []string{"", d1} {
			if err := lk.ReplaceCurrent(d2, exp); !errors.Is(err, ErrInvalidCurrent) {
				t.Fatalf("ReplaceCurrent(d2, %q) on corrupt = %v, want ErrInvalidCurrent", exp, err)
			}
		}
		raw, err := os.ReadFile(filepath.Join(dir, CurrentName))
		if err != nil || string(raw) != corrupt {
			t.Fatalf("corrupt CURRENT was modified: %q, %v", raw, err)
		}
	})

	t.Run("refuses_symlink_without_modifying", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, "target"), []byte(d1+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("target", filepath.Join(dir, CurrentName)); err != nil {
			t.Skipf("creating symbolic links needs privilege on this host: %v", err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		lk, err := d.Lock(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer lk.Release()

		for _, exp := range []string{"", d1} {
			if err := lk.ReplaceCurrent(d2, exp); !errors.Is(err, ErrUnsafeLayout) {
				t.Fatalf("ReplaceCurrent(d2, %q) on symlink = %v, want ErrUnsafeLayout", exp, err)
			}
		}
		fi, err := os.Lstat(filepath.Join(dir, CurrentName))
		if err != nil || fi.Mode()&fs.ModeSymlink == 0 {
			t.Fatalf("symlink CURRENT was modified: fi=%v, err=%v", fi, err)
		}
	})

	t.Run("refuses_directory_without_modifying", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Mkdir(filepath.Join(dir, CurrentName), 0o755); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		lk, err := d.Lock(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer lk.Release()

		for _, exp := range []string{"", d1} {
			if err := lk.ReplaceCurrent(d2, exp); !errors.Is(err, ErrUnsafeLayout) {
				t.Fatalf("ReplaceCurrent(d2, %q) on dir = %v, want ErrUnsafeLayout", exp, err)
			}
		}
		fi, err := os.Lstat(filepath.Join(dir, CurrentName))
		if err != nil || !fi.IsDir() {
			t.Fatalf("directory CURRENT was modified: fi=%v, err=%v", fi, err)
		}
	})
}

func TestReplaceCurrentConcurrent(t *testing.T) {
	const workers = 8
	ctx := context.Background()

	runRace := func(t *testing.T, expected string) {
		t.Helper()
		dir := t.TempDir()
		if expected != "" {
			if err := os.WriteFile(filepath.Join(dir, CurrentName), []byte(expected+"\n"), 0o644); err != nil {
				t.Fatal(err)
			}
		}

		digests := make([]string, workers)
		for i := range workers {
			digests[i] = testDigest(fmt.Sprintf("worker-%d-%s", i, expected))
		}

		var ready sync.WaitGroup
		ready.Add(workers)
		start := make(chan struct{})
		var done sync.WaitGroup
		done.Add(workers)
		errs := make([]error, workers)

		for i := range workers {
			go func(idx int) {
				defer done.Done()
				d, err := OpenDir(dir)
				if err != nil {
					ready.Done()
					errs[idx] = err
					return
				}
				defer d.Close()

				ready.Done()
				<-start

				lk, err := d.Lock(ctx)
				if err != nil {
					errs[idx] = err
					return
				}
				defer lk.Release()
				errs[idx] = lk.ReplaceCurrent(digests[idx], expected)
			}(i)
		}

		ready.Wait()
		close(start)
		done.Wait()

		winner := -1
		mismatches := 0
		for i, err := range errs {
			switch {
			case err == nil:
				if winner != -1 {
					t.Fatalf("multiple winners: worker %d and worker %d both succeeded", winner, i)
				}
				winner = i
			case errors.Is(err, ErrCurrentMismatch):
				mismatches++
			default:
				t.Fatalf("worker %d unexpected error: %v", i, err)
			}
		}
		if winner == -1 || mismatches != workers-1 {
			t.Fatalf("winner=%d, mismatches=%d, want 1 winner and %d mismatches", winner, mismatches, workers-1)
		}

		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		got, exists, err := d.ReadCurrent()
		if err != nil || !exists || got != digests[winner] {
			t.Fatalf("final CURRENT = (%q, %v, %v), want winner %q", got, exists, err, digests[winner])
		}
		ents, err := os.ReadDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		for _, e := range ents {
			if TempOf(CurrentName, e.Name()) {
				t.Fatalf("leftover temp file %q", e.Name())
			}
		}
	}

	t.Run("from_absent", func(t *testing.T) {
		runRace(t, "")
	})
	t.Run("from_existing", func(t *testing.T) {
		runRace(t, testDigest("initial-D0"))
	})
}

func TestLockCancellation(t *testing.T) {
	dir := t.TempDir()
	d1, err := OpenDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d1.Close()

	locked := make(chan struct{})
	release := make(chan struct{})
	holderDone := make(chan error, 1)
	go func() {
		lk, err := d1.Lock(context.Background())
		if err != nil {
			holderDone <- err
			close(locked)
			return
		}
		close(locked)
		<-release
		holderDone <- lk.Release()
	}()
	<-locked

	d2, err := OpenDir(dir)
	if err != nil {
		close(release)
		t.Fatal(err)
	}
	defer d2.Close()

	// Already-canceled context fails immediately.
	canceled, cancel := context.WithCancel(context.Background())
	cancel()
	if lk, err := d2.Lock(canceled); !errors.Is(err, context.Canceled) {
		lk.Release()
		close(release)
		t.Fatalf("Lock(already canceled) = %v, want context.Canceled", err)
	}

	// Context with short deadline expires while contended.
	deadlineCtx, deadlineCancel := context.WithTimeout(context.Background(), 20*time.Millisecond)
	defer deadlineCancel()
	if lk, err := d2.Lock(deadlineCtx); !errors.Is(err, context.DeadlineExceeded) {
		lk.Release()
		close(release)
		t.Fatalf("Lock(deadline) = %v, want context.DeadlineExceeded", err)
	}

	// Active cancellation wakes up a contended Lock promptly once contention
	// has actually been reached.
	contended := make(chan struct{})
	var contendedOnce sync.Once
	prevHook := onLockContended
	onLockContended = func() {
		contendedOnce.Do(func() { close(contended) })
	}
	waitCtx, waitCancel := context.WithCancel(context.Background())
	waitDone := make(chan error, 1)
	go func() {
		lk, err := d2.Lock(waitCtx)
		if lk != nil {
			_ = lk.Release()
		}
		waitDone <- err
	}()
	select {
	case <-contended:
	case err := <-waitDone:
		onLockContended = prevHook
		waitCancel()
		close(release)
		t.Fatalf("Lock returned before hitting contention: %v", err)
	case <-time.After(5 * time.Second):
		waitCancel()
		<-waitDone
		onLockContended = prevHook
		close(release)
		t.Fatal("Lock did not reach contention")
	}
	waitCancel()
	select {
	case err := <-waitDone:
		onLockContended = prevHook
		if !errors.Is(err, context.Canceled) {
			close(release)
			t.Fatalf("Lock(canceled while waiting) = %v, want context.Canceled", err)
		}
	case <-time.After(5 * time.Second):
		close(release)
		<-waitDone
		onLockContended = prevHook
		t.Fatal("Lock did not return promptly after context cancellation")
	}

	// Releasing holder allows d2 to acquire the lock.
	close(release)
	if err := <-holderDone; err != nil {
		t.Fatalf("holder error: %v", err)
	}
	lk, err := d2.Lock(context.Background())
	if err != nil {
		t.Fatalf("Lock after holder release: %v", err)
	}
	if err := lk.Release(); err != nil {
		t.Fatalf("Release: %v", err)
	}
}

func TestLockRefusesUnsafeLayout(t *testing.T) {
	ctx := context.Background()

	t.Run("workspace_is_file", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, Workspace), []byte("x"), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		if lk, err := d.Lock(ctx); !errors.Is(err, ErrUnsafeLayout) {
			lk.Release()
			t.Fatalf("Lock(.swath file) = %v, want ErrUnsafeLayout", err)
		}
	})

	t.Run("workspace_is_symlink", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.Symlink(t.TempDir(), filepath.Join(dir, Workspace)); err != nil {
			t.Skipf("creating symbolic links needs privilege on this host: %v", err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		if lk, err := d.Lock(ctx); !errors.Is(err, ErrUnsafeLayout) {
			lk.Release()
			t.Fatalf("Lock(.swath symlink) = %v, want ErrUnsafeLayout", err)
		}
	})

	t.Run("lock_is_directory", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, Workspace, LockName), 0o755); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		if lk, err := d.Lock(ctx); !errors.Is(err, ErrUnsafeLayout) {
			lk.Release()
			t.Fatalf("Lock(.swath/lock dir) = %v, want ErrUnsafeLayout", err)
		}
	})

	t.Run("lock_is_symlink", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.MkdirAll(filepath.Join(dir, Workspace), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, Workspace, "other"), nil, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink("other", filepath.Join(dir, Workspace, LockName)); err != nil {
			t.Skipf("creating symbolic links needs privilege on this host: %v", err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		if lk, err := d.Lock(ctx); !errors.Is(err, ErrUnsafeLayout) {
			lk.Release()
			t.Fatalf("Lock(.swath/lock symlink) = %v, want ErrUnsafeLayout", err)
		}
	})
}

func TestCleanCurrentTemps(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d1 := testDigest("snap-1")

	if err := os.WriteFile(filepath.Join(dir, CurrentName), []byte(d1+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".CURRENT.01234567.tmp"), []byte("stale"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ".CURRENT.deadbeef.tmp"), []byte("stale2"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.Mkdir(filepath.Join(dir, ".CURRENT.adir.tmp"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, ManifestName), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(dir, "notes.txt"), []byte("keep"), 0o644); err != nil {
		t.Fatal(err)
	}

	d, err := OpenDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	lk, err := d.Lock(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lk.Release()

	if err := lk.CleanCurrentTemps(func(name string) bool { return name == ".CURRENT.deadbeef.tmp" }); err != nil {
		t.Fatalf("CleanCurrentTemps: %v", err)
	}

	if _, err := os.Lstat(filepath.Join(dir, ".CURRENT.01234567.tmp")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf(".CURRENT.01234567.tmp survived CleanCurrentTemps: %v", err)
	}
	for _, kept := range []string{CurrentName, ManifestName, "notes.txt", ".CURRENT.adir.tmp", ".CURRENT.deadbeef.tmp"} {
		if _, err := os.Lstat(filepath.Join(dir, kept)); err != nil {
			t.Errorf("%s should survive CleanCurrentTemps: %v", kept, err)
		}
	}
	if err := lk.CleanCurrentTemps(nil); err != nil {
		t.Fatalf("CleanCurrentTemps(nil): %v", err)
	}
	if _, err := os.Lstat(filepath.Join(dir, ".CURRENT.deadbeef.tmp")); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf(".CURRENT.deadbeef.tmp survived CleanCurrentTemps(nil): %v", err)
	}
	if got, exists, err := d.ReadCurrent(); err != nil || !exists || got != d1 {
		t.Fatalf("CURRENT after CleanCurrentTemps = (%q, %v, %v), want %q", got, exists, err, d1)
	}

	// Second call with no temp files left is a clean no-op.
	if err := lk.CleanCurrentTemps(nil); err != nil {
		t.Fatalf("second CleanCurrentTemps: %v", err)
	}
}

func TestReplaceCurrentFirstInstallSyncsRoot(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	d1 := testDigest("snap-first-sync")

	d, err := OpenDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	lk, err := d.Lock(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lk.Release()

	rootSyncErr := errors.New("injected root sync error")
	var syncedRoot bool
	unset := faults.SetIO(func(op, name string, _ []byte) (int, error) {
		if op == "sync" && !TempOf(CurrentName, filepath.Base(name)) {
			syncedRoot = true
			return 0, rootSyncErr
		}
		return 0, nil
	})
	err = lk.ReplaceCurrent(d1, "")
	unset()

	if !syncedRoot {
		t.Fatal("ReplaceCurrent first install did not sync root directory")
	}
	if !errors.Is(err, rootSyncErr) {
		t.Fatalf("ReplaceCurrent error = %v, want %v", err, rootSyncErr)
	}
	// CURRENT was installed and temp was cleaned up even though root sync failed.
	if got, exists, rerr := d.ReadCurrent(); rerr != nil || !exists || got != d1 {
		t.Fatalf("ReadCurrent after sync fault = (%q, %v, %v), want (%q, true, nil)", got, exists, rerr, d1)
	}
}

func TestDirLockVerifyAndMutationGuards(t *testing.T) {
	ctx := context.Background()
	d1 := testDigest("snap-lock-1")
	d2 := testDigest("snap-lock-2")

	var nilLock *DirLock
	if err := nilLock.Verify(); err == nil {
		t.Fatal("(*DirLock)(nil).Verify() succeeded")
	}

	t.Run("verify_and_release", func(t *testing.T) {
		dir := t.TempDir()
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		lk, err := d.Lock(ctx)
		if err != nil {
			t.Fatal(err)
		}
		if err := lk.Verify(); err != nil {
			t.Fatalf("Verify while held: %v", err)
		}
		if err := lk.Release(); err != nil {
			t.Fatal(err)
		}
		if err := lk.Verify(); err == nil {
			t.Fatal("Verify succeeded after Release")
		}
	})

	replaceLockFile := func(t *testing.T, dir string) {
		t.Helper()
		lockPath := filepath.Join(dir, Workspace, LockName)
		before, err := os.Lstat(lockPath)
		if err != nil {
			t.Fatal(err)
		}
		replacement := filepath.Join(dir, Workspace, LockName+".new")
		if err := os.WriteFile(replacement, []byte("new-lock"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Rename(replacement, lockPath); err != nil {
			if runtime.GOOS == "windows" {
				t.Skipf("Windows prevents replacing an open lock file: %v", err)
			}
			t.Fatal(err)
		}
		after, err := os.Lstat(lockPath)
		if err != nil {
			t.Fatal(err)
		}
		if os.SameFile(before, after) {
			t.Fatal("replacement lock file unexpectedly reused the same inode")
		}
	}

	t.Run("replaced_lock_file_refused_before_read", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, CurrentName), []byte(d1+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, ".CURRENT.12345678.tmp"), []byte("stale"), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		lk, err := d.Lock(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer lk.Release()

		replaceLockFile(t, dir)

		if err := lk.Verify(); err == nil {
			t.Fatal("Verify succeeded after .swath/lock was replaced")
		}
		if err := lk.ReplaceCurrent(d2, d1); err == nil {
			t.Fatal("ReplaceCurrent succeeded after .swath/lock was replaced")
		}
		if got, exists, err := d.ReadCurrent(); err != nil || !exists || got != d1 {
			t.Fatalf("CURRENT changed to (%q, %v, %v), want %q", got, exists, err, d1)
		}
		if err := lk.CleanCurrentTemps(nil); err == nil {
			t.Fatal("CleanCurrentTemps succeeded after .swath/lock was replaced")
		}
		if _, err := os.Lstat(filepath.Join(dir, ".CURRENT.12345678.tmp")); err != nil {
			t.Fatalf("temp file was removed despite lost lock: %v", err)
		}
	})

	t.Run("replaced_lock_file_refused_before_commit", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, CurrentName), []byte(d1+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		lk, err := d.Lock(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer lk.Release()

		// Swap .swath/lock right after syncing the temp file, so the first
		// Verify passed and the second Verify right before rename catches it.
		var swapped bool
		var swapErr error
		unset := faults.SetIO(func(op, name string, _ []byte) (int, error) {
			if op == "sync" && !swapped && TempOf(CurrentName, filepath.Base(name)) {
				swapped = true
				lockPath := filepath.Join(dir, Workspace, LockName)
				replacement := filepath.Join(dir, Workspace, LockName+".new")
				if err := os.WriteFile(replacement, []byte("new-lock"), 0o644); err != nil {
					swapErr = err
					return 0, nil
				}
				swapErr = os.Rename(replacement, lockPath)
			}
			return 0, nil
		})
		err = lk.ReplaceCurrent(d2, d1)
		unset()

		if swapErr != nil {
			if runtime.GOOS == "windows" {
				t.Skipf("Windows prevents replacing an open lock file: %v", swapErr)
			}
			t.Fatal(swapErr)
		}
		if !swapped {
			t.Fatal("did not intercept temp file sync")
		}
		if err == nil {
			t.Fatal("ReplaceCurrent succeeded after .swath/lock was replaced before rename")
		}
		if got, exists, rerr := d.ReadCurrent(); rerr != nil || !exists || got != d1 {
			t.Fatalf("CURRENT changed to (%q, %v, %v), want %q", got, exists, rerr, d1)
		}
		ents, rerr := os.ReadDir(dir)
		if rerr != nil {
			t.Fatal(rerr)
		}
		for _, e := range ents {
			if TempOf(CurrentName, e.Name()) {
				t.Fatalf("leftover temp file %q after refused ReplaceCurrent", e.Name())
			}
		}
	})

	t.Run("replaced_workspace_dir_refused", func(t *testing.T) {
		dir := t.TempDir()
		if err := os.WriteFile(filepath.Join(dir, CurrentName), []byte(d1+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		lk, err := d.Lock(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer lk.Release()

		if err := os.Rename(filepath.Join(dir, Workspace), filepath.Join(dir, Workspace+".old")); err != nil {
			if runtime.GOOS == "windows" {
				t.Skipf("Windows prevents renaming an open workspace directory: %v", err)
			}
			t.Fatal(err)
		}
		if err := os.Mkdir(filepath.Join(dir, Workspace), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(dir, Workspace, LockName), nil, 0o644); err != nil {
			t.Fatal(err)
		}

		if err := lk.Verify(); err == nil {
			t.Fatal("Verify succeeded after .swath was replaced")
		}
		if err := lk.ReplaceCurrent(d2, d1); err == nil {
			t.Fatal("ReplaceCurrent succeeded after .swath was replaced")
		}
		if got, exists, err := d.ReadCurrent(); err != nil || !exists || got != d1 {
			t.Fatalf("CURRENT changed to (%q, %v, %v), want %q", got, exists, err, d1)
		}
	})

	t.Run("replaced_lock_file_refused_before_clean_unlink", func(t *testing.T) {
		dir := t.TempDir()
		temps := []string{".CURRENT.11111111.tmp", ".CURRENT.22222222.tmp"}
		for _, name := range temps {
			if err := os.WriteFile(filepath.Join(dir, name), []byte("stale"), 0o644); err != nil {
				t.Fatal(err)
			}
		}
		d, err := OpenDir(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()
		lk, err := d.Lock(ctx)
		if err != nil {
			t.Fatal(err)
		}
		defer lk.Release()

		// Swap .swath/lock inside keep() after CleanCurrentTemps's initial
		// Verify() has already passed, so only the per-unlink Verify() catches it.
		var swapped bool
		err = lk.CleanCurrentTemps(func(string) bool {
			if !swapped {
				swapped = true
				replaceLockFile(t, dir)
			}
			return false
		})
		if !swapped {
			t.Fatal("keep callback was not invoked")
		}
		if err == nil {
			t.Fatal("CleanCurrentTemps succeeded after .swath/lock was replaced before unlink")
		}
		for _, name := range temps {
			if _, statErr := os.Lstat(filepath.Join(dir, name)); statErr != nil {
				t.Errorf("%s was unlinked despite lost lock: %v", name, statErr)
			}
		}
	})
}

func TestReadCurrentConcurrentWithReplace(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()

	const (
		numReaders  = 4
		numReplaces = 64
	)
	digests := make([]string, numReplaces+1)
	valid := make(map[string]struct{}, numReplaces+1)
	for i := range digests {
		digests[i] = testDigest(fmt.Sprintf("concurrent-read-snap-%d", i))
		valid[digests[i]] = struct{}{}
	}

	writerDir, err := OpenDir(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer writerDir.Close()
	lk, err := writerDir.Lock(ctx)
	if err != nil {
		t.Fatal(err)
	}
	defer lk.Release()
	if err := lk.ReplaceCurrent(digests[0], ""); err != nil {
		t.Fatalf("initial ReplaceCurrent: %v", err)
	}

	var ready sync.WaitGroup
	ready.Add(numReaders + 1)
	start := make(chan struct{})
	stop := make(chan struct{})
	var readersDone sync.WaitGroup
	readersDone.Add(numReaders)

	var totalReads atomic.Int64
	errCh := make(chan error, numReaders+1)

	for range numReaders {
		go func() {
			defer readersDone.Done()
			rd, err := OpenDir(dir)
			if err != nil {
				ready.Done()
				errCh <- err
				return
			}
			defer rd.Close()

			ready.Done()
			<-start

			for {
				got, exists, err := rd.ReadCurrent()
				if err != nil {
					errCh <- fmt.Errorf("ReadCurrent during ReplaceCurrent: %w", err)
					return
				}
				if !exists {
					errCh <- errors.New("ReadCurrent reported CURRENT absent during ReplaceCurrent")
					return
				}
				if _, ok := valid[got]; !ok {
					errCh <- fmt.Errorf("ReadCurrent returned unknown digest %q", got)
					return
				}
				totalReads.Add(1)
				select {
				case <-stop:
					return
				default:
				}
			}
		}()
	}

	writerDone := make(chan struct{})
	go func() {
		defer close(writerDone)
		ready.Done()
		<-start
		for i := 1; i <= numReplaces; i++ {
			if err := lk.ReplaceCurrent(digests[i], digests[i-1]); err != nil {
				errCh <- fmt.Errorf("ReplaceCurrent step %d: %w", i, err)
				return
			}
		}
	}()

	ready.Wait()
	close(start)
	<-writerDone
	close(stop)
	readersDone.Wait()
	close(errCh)

	for err := range errCh {
		t.Fatal(err)
	}
	if totalReads.Load() == 0 {
		t.Fatal("readers executed 0 ReadCurrent calls")
	}
	if got, exists, err := writerDir.ReadCurrent(); err != nil || !exists || got != digests[numReplaces] {
		t.Fatalf("final CURRENT = (%q, %v, %v), want %q", got, exists, err, digests[numReplaces])
	}
}
