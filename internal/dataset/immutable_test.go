// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package dataset

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	"github.com/varveio/swath/internal/faults"
)

// TestInstallSyncsTheDirectoryItWrote: the directory moved aside and
// another put at its name between the link and the sync (a hold on
// afterLink) fails the install: the directory written is not the one the
// name reaches, so the name made would name nothing a reader finds.
func TestInstallSyncsTheDirectoryItWrote(t *testing.T) {
	ds := t.TempDir()
	sub := openSub(t, ds, "manifests")
	defer func() { afterLink = func(string, string) {} }()
	afterLink = func(dir, _ string) {
		if err := os.Rename(filepath.Join(ds, dir), filepath.Join(ds, "aside")); err != nil {
			t.Error(err)
		}
		if err := os.Mkdir(filepath.Join(ds, dir), 0o755); err != nil {
			t.Error(err)
		}
	}
	tmp, sum := writeTemp(t, sub, "{}")
	if err := sub.Install(tmp, sum+".json", sum); err == nil {
		t.Fatal("an install into a directory moved aside succeeded")
	}
}

// TestInstallNeverReplaces: a name that holds the same bytes takes the
// install (a concurrent one made it), one that holds others is refused
// (fs.ErrExist) and keeps its bytes; the installed file has the bytes.
func TestInstallNeverReplaces(t *testing.T) {
	ds := t.TempDir()
	sub := openSub(t, ds, "patches")
	tmp, sum := writeTemp(t, sub, "bytes")
	if err := sub.Install(tmp, "x", sum); err != nil {
		t.Fatal(err)
	}
	if b, err := os.ReadFile(filepath.Join(ds, "patches", "x")); err != nil || string(b) != "bytes" {
		t.Fatalf("installed x = %q, %v", b, err)
	}
	if err := sub.Install(tmp, "x", sum); err != nil {
		t.Fatalf("the same bytes again: %v", err)
	}

	other, otherSum := writeTemp(t, sub, "other")
	if err := sub.Install(other, "x", otherSum); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("other bytes at the name: %v, want fs.ErrExist", err)
	}
	if b, _ := os.ReadFile(filepath.Join(ds, "patches", "x")); string(b) != "bytes" {
		t.Fatalf("x replaced: %q", b)
	}
}

// TestHoldsSameBytes: a regular file with the same bytes is accepted, one
// with others is refused (fs.ErrExist).
func TestHoldsSameBytes(t *testing.T) {
	ds := t.TempDir()
	sub := openSub(t, ds, "patches")
	if err := os.WriteFile(filepath.Join(ds, "patches", "x"), []byte("bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	sum := sha256.Sum256([]byte("bytes"))
	if err := sub.holds("x", hex.EncodeToString(sum[:])); err != nil {
		t.Fatal(err)
	}
	if err := sub.holds("x", strings.Repeat("0", 64)); !errors.Is(err, fs.ErrExist) {
		t.Fatalf("other bytes: %v, want fs.ErrExist", err)
	}
}

// TestSubRefusesALink: a directory name that is a symbolic link, to a
// directory inside the Dir or out of it, is refused (ErrUnsafeLayout), and
// so is a file at the name.
func TestSubRefusesALink(t *testing.T) {
	ds := t.TempDir()
	if err := os.Mkdir(filepath.Join(ds, "real"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ds, "file"), nil, 0o644); err != nil {
		t.Fatal(err)
	}
	for _, link := range []struct{ name, target string }{{"inside", "real"}, {"outside", t.TempDir()}} {
		if err := os.Symlink(link.target, filepath.Join(ds, link.name)); err != nil {
			t.Skipf("creating symbolic links needs privilege on this host: %v", err)
		}
	}
	d, err := OpenDir(ds)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()
	for _, name := range []string{"inside", "outside", "file"} {
		if s, err := d.Sub(name, true); !errors.Is(err, ErrUnsafeLayout) {
			s.Close()
			t.Errorf("Sub(%q): %v, want ErrUnsafeLayout", name, err)
		}
	}
}

func openSub(t *testing.T, ds, name string) *Sub {
	t.Helper()
	d, err := OpenDir(ds)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { d.Close() })
	s, err := d.Sub(name, true)
	if err != nil {
		t.Fatal(err)
	}
	t.Cleanup(func() { s.Close() })
	return s
}

// writeTemp creates a synced file in s holding content and returns its
// name and its SHA-256.
func writeTemp(t *testing.T, s *Sub, content string) (string, string) {
	t.Helper()
	sum := sha256.Sum256([]byte(content))
	name := ".tmp-" + hex.EncodeToString(sum[:4])
	f, err := s.Create(name)
	if err != nil {
		t.Fatal(err)
	}
	if _, err := f.WriteString(content); err != nil {
		t.Fatal(err)
	}
	if err := errors.Join(f.Sync(), f.Close()); err != nil {
		t.Fatal(err)
	}
	return name, hex.EncodeToString(sum[:])
}

func TestDirSourceOpenPreservesParentErrors(t *testing.T) {
	ctx := context.Background()
	ds := t.TempDir()
	if err := os.MkdirAll(filepath.Join(ds, "real"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ds, "real", "f"), []byte("ok"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ds, "regfile"), []byte("not-a-dir"), 0o644); err != nil {
		t.Fatal(err)
	}

	d, err := OpenDir(ds)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// Missing parent directory wraps fs.ErrNotExist.
	if f, err := d.Source().Open(ctx, "missing/f"); !errors.Is(err, fs.ErrNotExist) {
		if f != nil {
			f.Close()
		}
		t.Fatalf("Source().Open(missing/f) = %v, want fs.ErrNotExist", err)
	}

	// Regular file as parent directory returns ErrUnsafeLayout, NOT fs.ErrNotExist.
	if f, err := d.Source().Open(ctx, "regfile/f"); !errors.Is(err, ErrUnsafeLayout) || errors.Is(err, fs.ErrNotExist) {
		if f != nil {
			f.Close()
		}
		t.Fatalf("Source().Open(regfile/f) = %v, want ErrUnsafeLayout without fs.ErrNotExist", err)
	}

	// Symlink as parent directory returns ErrUnsafeLayout, NOT fs.ErrNotExist.
	if err := os.Symlink("real", filepath.Join(ds, "linkdir")); err != nil {
		t.Skipf("creating symbolic links needs privilege on this host: %v", err)
	}
	if f, err := d.Source().Open(ctx, "linkdir/f"); !errors.Is(err, ErrUnsafeLayout) || errors.Is(err, fs.ErrNotExist) {
		if f != nil {
			f.Close()
		}
		t.Fatalf("Source().Open(linkdir/f) = %v, want ErrUnsafeLayout without fs.ErrNotExist", err)
	}
}

func TestDirStatPathChain(t *testing.T) {
	ds := t.TempDir()
	if err := os.WriteFile(filepath.Join(ds, "manifest.json"), []byte("root-bytes"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(ds, "data"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ds, "data", "part-00000.parquet"), []byte("12345"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(ds, "patches", "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ds, "patches", "sub", "p.parquet"), []byte("abcdef"), 0o644); err != nil {
		t.Fatal(err)
	}

	d, err := OpenDir(ds)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// Root-level regular file.
	fi, dirs, err := d.StatPathChain("manifest.json")
	if err != nil {
		t.Fatalf("StatPathChain(manifest.json): %v", err)
	}
	if fi.Size() != 10 || len(dirs) != 0 {
		t.Fatalf("manifest.json: size=%d dirs=%d, want size=10 dirs=0", fi.Size(), len(dirs))
	}

	// Single subdirectory.
	fi, dirs, err = d.StatPathChain("data/part-00000.parquet")
	if err != nil {
		t.Fatalf("StatPathChain(data/part-00000.parquet): %v", err)
	}
	dataInfo, err := os.Stat(filepath.Join(ds, "data"))
	if err != nil {
		t.Fatal(err)
	}
	if fi.Size() != 5 || len(dirs) != 1 || !os.SameFile(dirs[0], dataInfo) {
		t.Fatalf("data/part-00000.parquet: size=%d len(dirs)=%d same=%v", fi.Size(), len(dirs), len(dirs) == 1 && os.SameFile(dirs[0], dataInfo))
	}

	// Multi-level subdirectory chain.
	fi, dirs, err = d.StatPathChain("patches/sub/p.parquet")
	if err != nil {
		t.Fatalf("StatPathChain(patches/sub/p.parquet): %v", err)
	}
	patchesInfo, err := os.Stat(filepath.Join(ds, "patches"))
	if err != nil {
		t.Fatal(err)
	}
	subInfo, err := os.Stat(filepath.Join(ds, "patches", "sub"))
	if err != nil {
		t.Fatal(err)
	}
	if fi.Size() != 6 || len(dirs) != 2 || !os.SameFile(dirs[0], patchesInfo) || !os.SameFile(dirs[1], subInfo) {
		t.Fatalf("patches/sub/p.parquet: size=%d len(dirs)=%d", fi.Size(), len(dirs))
	}

	// Missing paths return fs.ErrNotExist.
	for _, rel := range []string{"absent.json", "data/absent.parquet", "no-such-dir/f"} {
		if _, _, err := d.StatPathChain(rel); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("StatPathChain(%q) = %v, want fs.ErrNotExist", rel, err)
		}
	}

	// Non-regular target or non-directory parent returns ErrUnsafeLayout.
	for _, rel := range []string{"data", "manifest.json/child"} {
		if _, _, err := d.StatPathChain(rel); !errors.Is(err, ErrUnsafeLayout) {
			t.Errorf("StatPathChain(%q) = %v, want ErrUnsafeLayout", rel, err)
		}
	}

	// Invalid relative paths are refused.
	for _, rel := range []string{"", "/manifest.json", "data/", "data//part-00000.parquet", ".", "..", "data/../manifest.json"} {
		if _, _, err := d.StatPathChain(rel); err == nil {
			t.Errorf("StatPathChain(%q) succeeded, want error", rel)
		}
	}

	// Symlink file and symlink directory return ErrUnsafeLayout.
	if err := os.Symlink("manifest.json", filepath.Join(ds, "link-file")); err != nil {
		t.Skipf("creating symbolic links needs privilege on this host: %v", err)
	}
	if err := os.Symlink("data", filepath.Join(ds, "link-dir")); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{"link-file", "link-dir/part-00000.parquet"} {
		if _, _, err := d.StatPathChain(rel); !errors.Is(err, ErrUnsafeLayout) {
			t.Errorf("StatPathChain(%q) = %v, want ErrUnsafeLayout", rel, err)
		}
	}
}

func TestDirSyncFile(t *testing.T) {
	ds := t.TempDir()
	if err := os.WriteFile(filepath.Join(ds, "manifest.json"), []byte("{}"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(ds, "patches", "sub"), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ds, "patches", "sub", "p.parquet"), []byte("bytes"), 0o644); err != nil {
		t.Fatal(err)
	}

	d, err := OpenDir(ds)
	if err != nil {
		t.Fatal(err)
	}
	defer d.Close()

	// Root-level file: syncs file + root dir (2 sync calls).
	var syncCalls int
	unset := faults.SetIO(func(op, _ string, _ []byte) (int, error) {
		if op == "sync" {
			syncCalls++
		}
		return 0, nil
	})
	err = d.SyncFile("manifest.json")
	unset()
	if err != nil {
		t.Fatalf("SyncFile(manifest.json): %v", err)
	}
	if syncCalls != 2 {
		t.Fatalf("SyncFile(manifest.json) sync calls = %d, want 2 (file + root)", syncCalls)
	}

	// Nested file: syncs file + sub + patches + root (4 sync calls).
	syncCalls = 0
	unset = faults.SetIO(func(op, _ string, _ []byte) (int, error) {
		if op == "sync" {
			syncCalls++
		}
		return 0, nil
	})
	err = d.SyncFile("patches/sub/p.parquet")
	unset()
	if err != nil {
		t.Fatalf("SyncFile(patches/sub/p.parquet): %v", err)
	}
	if syncCalls != 4 {
		t.Fatalf("SyncFile(patches/sub/p.parquet) sync calls = %d, want 4 (file + 2 subdirs + root)", syncCalls)
	}

	// Injected fault on file sync (1st) and dir sync (2nd) both fail SyncFile.
	for _, failAt := range []int{1, 2} {
		injected := errors.New("injected sync failure")
		n := 0
		unset = faults.SetIO(func(op, _ string, _ []byte) (int, error) {
			if op == "sync" {
				n++
				if n == failAt {
					return 0, injected
				}
			}
			return 0, nil
		})
		err = d.SyncFile("manifest.json")
		unset()
		if !errors.Is(err, injected) {
			t.Fatalf("SyncFile fault at sync #%d = %v, want %v", failAt, err, injected)
		}
	}

	// Missing file returns fs.ErrNotExist.
	if err := d.SyncFile("absent.json"); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("SyncFile(absent.json) = %v, want fs.ErrNotExist", err)
	}
	// Directory target returns ErrUnsafeLayout.
	if err := d.SyncFile("patches"); !errors.Is(err, ErrUnsafeLayout) {
		t.Errorf("SyncFile(patches dir) = %v, want ErrUnsafeLayout", err)
	}
	// Invalid relative path returns error.
	if err := d.SyncFile("../escape"); err == nil {
		t.Error("SyncFile(../escape) succeeded")
	}
	// Symlink file / parent returns ErrUnsafeLayout.
	if err := os.Symlink("manifest.json", filepath.Join(ds, "link-file")); err != nil {
		t.Skipf("creating symbolic links needs privilege on this host: %v", err)
	}
	if err := os.Symlink("patches", filepath.Join(ds, "link-dir")); err != nil {
		t.Fatal(err)
	}
	for _, rel := range []string{"link-file", "link-dir/sub/p.parquet"} {
		if err := d.SyncFile(rel); !errors.Is(err, ErrUnsafeLayout) {
			t.Errorf("SyncFile(%q) = %v, want ErrUnsafeLayout", rel, err)
		}
	}
}

// TestDirSyncFileDetectsReplacedPath verifies that SyncFile fails when a
// containing directory (e.g. manifests/) or the synced file itself is moved
// aside and replaced during the sync (Finding #A).
func TestDirSyncFileDetectsReplacedPath(t *testing.T) {
	t.Run("dir_moved_aside", func(t *testing.T) {
		ds := t.TempDir()
		rel := ManifestsDir + "/" + strings.Repeat("a", 64) + ".json"
		if err := os.MkdirAll(filepath.Join(ds, ManifestsDir), 0o755); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ds, filepath.FromSlash(rel)), []byte("{}"), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(ds)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()

		var swapped bool
		var swapErr error
		unset := faults.SetIO(func(op, _ string, _ []byte) (int, error) {
			if op == "sync" && !swapped {
				swapped = true
				orig := filepath.Join(ds, ManifestsDir)
				aside := filepath.Join(ds, ManifestsDir+".aside")
				if err := os.Rename(orig, aside); err != nil {
					swapErr = err
					return 0, nil
				}
				if err := os.Mkdir(orig, 0o755); err != nil {
					swapErr = err
					return 0, nil
				}
				swapErr = os.WriteFile(filepath.Join(ds, filepath.FromSlash(rel)), []byte("{}"), 0o644)
			}
			return 0, nil
		})
		err = d.SyncFile(rel)
		unset()

		if swapErr != nil {
			if runtime.GOOS == "windows" {
				t.Skipf("Windows prevents renaming an open directory: %v", swapErr)
			}
			t.Fatal(swapErr)
		}
		if !swapped {
			t.Fatal("did not intercept sync during SyncFile")
		}
		if err == nil {
			t.Fatal("SyncFile succeeded after manifests/ was moved aside and replaced")
		}
	})

	t.Run("file_replaced", func(t *testing.T) {
		ds := t.TempDir()
		rel := ManifestsDir + "/" + strings.Repeat("b", 64) + ".json"
		if err := os.MkdirAll(filepath.Join(ds, ManifestsDir), 0o755); err != nil {
			t.Fatal(err)
		}
		target := filepath.Join(ds, filepath.FromSlash(rel))
		if err := os.WriteFile(target, []byte("{}"), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(ds)
		if err != nil {
			t.Fatal(err)
		}
		defer d.Close()

		var syncCalls int
		var swapped bool
		var swapErr error
		unset := faults.SetIO(func(op, _ string, _ []byte) (int, error) {
			if op == "sync" {
				syncCalls++
				// Sync #1 is the file itself (closed right after); sync #2 is manifests/.
				if syncCalls == 2 && !swapped {
					swapped = true
					replacement := filepath.Join(ds, ManifestsDir, "replacement.tmp")
					if err := os.WriteFile(replacement, []byte(`{"replaced":true}`), 0o644); err != nil {
						swapErr = err
						return 0, nil
					}
					swapErr = os.Rename(replacement, target)
				}
			}
			return 0, nil
		})
		err = d.SyncFile(rel)
		unset()

		if swapErr != nil {
			t.Fatal(swapErr)
		}
		if !swapped {
			t.Fatal("did not intercept directory sync during SyncFile")
		}
		if err == nil {
			t.Fatal("SyncFile succeeded after target file was replaced during sync")
		}
	})
}
