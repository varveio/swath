// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package refresh_test

import (
	"context"
	"errors"
	"io/fs"
	"os"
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
	"github.com/varveio/swath/refresh"
)

// pruneFixture is a listing with three later versions: f/ and p/
// refreshed from the first, then a/b/ from f/'s, which so shares f/'s part,
// and the temporary files and the spill directory a crash left; it returns
// the tree, the dataset directory and the versions' digests.
func pruneFixture(t *testing.T) (root, ds string, versions []string) {
	t.Helper()
	root = filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds = listTree(t, root)
	first := initialDigest(t, ds)
	mk(t, root, "a/b/new", "f/new", "p/new")
	src := openSource(t, root)
	v1 := prepare(t, src, ds, first, "f/").ManifestSHA256
	v2 := prepare(t, src, ds, first, "p/").ManifestSHA256
	v3 := prepare(t, src, ds, v1, "a/b/").ManifestSHA256
	spill := filepath.Join(ds, "patches", ".part-89ab-spill.tmp", "spill-1")
	if err := os.MkdirAll(spill, 0o755); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"manifests/.manifest-0123.tmp", "patches/.part-4567.tmp", "patches/.part-89ab-spill.tmp/spill-1/00000001.spill"} {
		if err := os.WriteFile(filepath.Join(ds, filepath.FromSlash(name)), []byte("left"), 0o644); err != nil {
			t.Fatal(err)
		}
	}
	return root, ds, []string{v1, v2, v3}
}

// TestPruneKeepsCurrent: Prune with keep == nil when CURRENT names v2 keeps
// manifest.json, CURRENT, manifests/<v2>.json, and v2's parts, while
// removing v1, v3, their unreferenced parts, and orphaned .CURRENT.*.tmp
// files; both OpenDir (following CURRENT) and OpenDirSnapshot(..., initial)
// continue to read cleanly.
func TestPruneKeepsCurrent(t *testing.T) {
	ctx := context.Background()
	root, ds, versions := pruneFixture(t)
	first := initialDigest(t, ds)
	v1, v2, v3 := versions[0], versions[1], versions[2]

	if err := refresh.SetCurrent(ctx, ds, v2, ""); err != nil {
		t.Fatal(err)
	}
	beforeFirst := reads(t, openVersion(t, ds, first), root)
	beforeV2 := reads(t, openVersion(t, ds, v2), root)
	v2Parts := refreshPartsOf(t, ds, v2)

	orphan := filepath.Join(ds, ".CURRENT.deadbeef.tmp")
	if err := os.WriteFile(orphan, []byte("orphan"), 0o644); err != nil {
		t.Fatal(err)
	}
	unrelated := filepath.Join(ds, "notes.txt")
	if err := os.WriteFile(unrelated, []byte("keep me"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := refresh.Prune(ctx, ds, nil); err != nil {
		t.Fatalf("Prune: %v", err)
	}

	if cur, err := refresh.Current(ctx, ds); err != nil || cur != v2 {
		t.Fatalf("Current after Prune = (%q, %v), want (%q, nil)", cur, err, v2)
	}
	if _, err := os.Lstat(orphan); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("orphaned %s after Prune: %v, want removed", orphan, err)
	}
	if _, err := os.Stat(unrelated); err != nil {
		t.Fatalf("unrelated root file after Prune: %v", err)
	}
	if got := dirNames(t, filepath.Join(ds, "manifests")); !slices.Equal(got, []string{v2 + ".json"}) {
		t.Fatalf("manifests/ holds %v after Prune, want [%s.json]", got, v2)
	}
	gotParts := dirNames(t, filepath.Join(ds, "patches"))
	var wantParts []string
	for _, p := range v2Parts {
		wantParts = append(wantParts, strings.TrimPrefix(p, "patches/"))
	}
	slices.Sort(gotParts)
	slices.Sort(wantParts)
	if !slices.Equal(gotParts, wantParts) {
		t.Fatalf("patches/ holds %v after Prune, want v2's parts %v", gotParts, wantParts)
	}
	for _, removed := range []string{v1, v3} {
		if _, err := reader.OpenDirSnapshot(ctx, ds, removed, seekparquet.OpenOptions{}); err == nil {
			t.Errorf("removed snapshot %s still opens after Prune", removed)
		}
	}
	compareReads(t, "OpenDir (v2) after Prune", reads(t, openCurrentView(t, ds), root), beforeV2)
	compareReads(t, "initial snapshot after Prune", reads(t, openVersion(t, ds, first), root), beforeFirst)
}

// TestPruneRefusesBrokenCurrent: Prune refuses and removes nothing when
// CURRENT is corrupt, a symlink, or names a missing, tampered, or foreign
// snapshot (including a rollback CURRENT whose manifests/<initial>.json
// copy is missing).
func TestPruneRefusesBrokenCurrent(t *testing.T) {
	ctx := context.Background()

	checkUnchanged := func(t *testing.T, name string, setup func(t *testing.T, ds string, versions []string), wantErr error) {
		t.Helper()
		t.Run(name, func(t *testing.T) {
			_, ds, versions := pruneFixture(t)
			orphan := filepath.Join(ds, ".CURRENT.deadbeef.tmp")
			if err := os.WriteFile(orphan, []byte("orphan"), 0o644); err != nil {
				t.Fatal(err)
			}
			setup(t, ds, versions)

			beforeManifests := dirNames(t, filepath.Join(ds, "manifests"))
			beforePatches := dirNames(t, filepath.Join(ds, "patches"))

			err := refresh.Prune(ctx, ds, nil)
			if err == nil {
				t.Fatalf("%s: Prune succeeded, want error", name)
			}
			if wantErr != nil && !errors.Is(err, wantErr) {
				t.Fatalf("%s: Prune error = %v, want %v", name, err, wantErr)
			}
			if got := dirNames(t, filepath.Join(ds, "manifests")); !slices.Equal(got, beforeManifests) {
				t.Fatalf("%s: manifests/ changed: got %v, want %v", name, got, beforeManifests)
			}
			if got := dirNames(t, filepath.Join(ds, "patches")); !slices.Equal(got, beforePatches) {
				t.Fatalf("%s: patches/ changed: got %v, want %v", name, got, beforePatches)
			}
			if _, err := os.Lstat(orphan); err != nil {
				t.Fatalf("%s: orphaned temp removed on failed Prune: %v", name, err)
			}
		})
	}

	checkUnchanged(t, "corrupt CURRENT", func(t *testing.T, ds string, _ []string) {
		if err := os.WriteFile(filepath.Join(ds, dataset.CurrentName), []byte("corrupt\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}, dataset.ErrInvalidCurrent)

	checkUnchanged(t, "symlink CURRENT", func(t *testing.T, ds string, versions []string) {
		target := filepath.Join(t.TempDir(), "target")
		if err := os.WriteFile(target, []byte(versions[0]+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, filepath.Join(ds, dataset.CurrentName)); err != nil {
			t.Skipf("creating symbolic links needs privilege on this host: %v", err)
		}
	}, dataset.ErrUnsafeLayout)

	checkUnchanged(t, "missing target snapshot", func(t *testing.T, ds string, _ []string) {
		missing := strings.Repeat("a", 64) + "\n"
		if err := os.WriteFile(filepath.Join(ds, dataset.CurrentName), []byte(missing), 0o644); err != nil {
			t.Fatal(err)
		}
	}, nil)

	checkUnchanged(t, "tampered target snapshot", func(t *testing.T, ds string, versions []string) {
		if err := refresh.SetCurrent(ctx, ds, versions[1], ""); err != nil {
			t.Fatal(err)
		}
		p := filepath.Join(ds, "manifests", versions[1]+".json")
		raw, err := os.ReadFile(p)
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(p, append(raw, ' '), 0o644); err != nil {
			t.Fatal(err)
		}
	}, nil)

	checkUnchanged(t, "foreign target snapshot", func(t *testing.T, ds string, _ []string) {
		otherRoot := filepath.Join(t.TempDir(), "other")
		mk(t, otherRoot, baseTree...)
		otherDS := listTree(t, otherRoot)
		otherInit := initialDigest(t, otherDS)
		mk(t, otherRoot, "f/foreign")
		foreign := prepare(t, openSource(t, otherRoot), otherDS, otherInit, "f/").ManifestSHA256
		raw, err := os.ReadFile(filepath.Join(otherDS, "manifests", foreign+".json"))
		if err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ds, "manifests", foreign+".json"), raw, 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(filepath.Join(ds, dataset.CurrentName), []byte(foreign+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}, nil)

	checkUnchanged(t, "rollback CURRENT missing manifests copy", func(t *testing.T, ds string, _ []string) {
		first := initialDigest(t, ds)
		if err := os.WriteFile(filepath.Join(ds, dataset.CurrentName), []byte(first+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
	}, nil)
}

// TestPruneAfterRollbackToInitial: when CURRENT names the initial snapshot
// (installed at manifests/<initial>.json by SetCurrent), Prune with no keep
// keeps CURRENT and manifests/<initial>.json intact, removes all other
// snapshots, patches, and orphaned .CURRENT.*.tmp files, and OpenDir reads
// cleanly.
func TestPruneAfterRollbackToInitial(t *testing.T) {
	ctx := context.Background()
	root, ds, versions := pruneFixture(t)
	first := initialDigest(t, ds)
	beforeFirst := reads(t, openVersion(t, ds, first), root)

	if err := refresh.SetCurrent(ctx, ds, versions[1], ""); err != nil {
		t.Fatal(err)
	}
	if err := refresh.SetCurrent(ctx, ds, first, versions[1]); err != nil {
		t.Fatal(err)
	}
	orphan := filepath.Join(ds, ".CURRENT.cafe1234.tmp")
	if err := os.WriteFile(orphan, []byte("orphan"), 0o644); err != nil {
		t.Fatal(err)
	}

	if err := refresh.Prune(ctx, ds, nil); err != nil {
		t.Fatalf("Prune after rollback: %v", err)
	}

	if cur, err := refresh.Current(ctx, ds); err != nil || cur != first {
		t.Fatalf("Current after Prune = (%q, %v), want (%q, nil)", cur, err, first)
	}
	if got := dirNames(t, filepath.Join(ds, "manifests")); !slices.Equal(got, []string{first + ".json"}) {
		t.Fatalf("manifests/ holds %v after Prune, want [%s.json]", got, first)
	}
	if _, err := os.Lstat(filepath.Join(ds, "patches")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("patches/ after Prune: %v, want removed", err)
	}
	if _, err := os.Lstat(orphan); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("orphaned %s after Prune: %v, want removed", orphan, err)
	}
	compareReads(t, "OpenDir after rollback + Prune", reads(t, openCurrentView(t, ds), root), beforeFirst)
	compareReads(t, "OpenDirSnapshot(initial) after rollback + Prune", reads(t, openVersion(t, ds, first), root), beforeFirst)
}

// TestPruneSyncsRootBeforeDeleting verifies SNAPSHOT-8: when a prior
// SetCurrent updated CURRENT to v2 but failed to sync the dataset root,
// Prune refuses to delete v1 while root sync fails, and deletes v1 once
// root sync succeeds.
func TestPruneSyncsRootBeforeDeleting(t *testing.T) {
	ctx := context.Background()
	_, ds, _, v1, v2 := currentFixture(t)

	if err := refresh.SetCurrent(ctx, ds, v1, ""); err != nil {
		t.Fatal(err)
	}

	injected := errors.New("injected root dir sync failure")
	curPath := filepath.Join(ds, dataset.CurrentName)
	restore := faults.SetIO(func(op, _ string, _ []byte) (int, error) {
		if op == "sync" {
			if raw, err := os.ReadFile(curPath); err == nil && string(raw) == v2+"\n" {
				return 0, injected
			}
		}
		return 0, nil
	})
	defer restore()

	if err := refresh.SetCurrent(ctx, ds, v2, v1); !errors.Is(err, injected) {
		t.Fatalf("SetCurrent(v2, v1) with root sync fault = %v, want %v", err, injected)
	}
	// CURRENT now points to v2, but root directory sync failed.
	if got, err := refresh.Current(ctx, ds); err != nil || got != v2 {
		t.Fatalf("Current after failed root sync = (%q, %v), want (%q, nil)", got, err, v2)
	}

	// Prune while root sync still fails must fail and leave v1 intact.
	if err := refresh.Prune(ctx, ds, nil); !errors.Is(err, injected) {
		t.Fatalf("Prune with root sync fault = %v, want %v", err, injected)
	}
	if _, err := os.Stat(filepath.Join(ds, "manifests", v1+".json")); err != nil {
		t.Fatalf("v1 manifest removed despite failed pre-prune root sync: %v", err)
	}
	d, err := reader.OpenDirSnapshot(ctx, ds, v1, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatalf("v1 no longer opens after refused Prune: %v", err)
	}
	if err := d.Close(); err != nil {
		t.Fatalf("close v1: %v", err)
	}

	// Once root sync succeeds, Prune succeeds and deletes v1.
	restore()
	if err := refresh.Prune(ctx, ds, nil); err != nil {
		t.Fatalf("Prune after clearing sync fault: %v", err)
	}
	if _, err := os.Lstat(filepath.Join(ds, "manifests", v1+".json")); !errors.Is(err, fs.ErrNotExist) {
		t.Fatalf("v1 manifest after Prune = %v, want removed", err)
	}
	if got, err := refresh.Current(ctx, ds); err != nil || got != v2 {
		t.Fatalf("Current after Prune = (%q, %v), want (%q, nil)", got, err, v2)
	}
}

// TestPrunePreservesAliasedPart verifies that Prune identifies live parts
// by resolved file identity (os.SameFile) as well as path strings, and
// refuses to remove anything if a live part path names a directory.
func TestPrunePreservesAliasedPart(t *testing.T) {
	ctx := context.Background()

	t.Run("hard-linked live part is preserved", func(t *testing.T) {
		root, ds, _ := pruneFixture(t)
		first := initialDigest(t, ds)
		liveParts := openDataset(t, ds, first).Metadata().Manifest.Files()
		if len(liveParts) == 0 {
			t.Fatal("fixture has no live parts")
		}
		livePath := filepath.Join(ds, filepath.FromSlash(liveParts[0].Path))

		// Hard-link the live part under a removable snapshot part name,
		// a temporary part name, and an orphaned CURRENT temp name.
		aliases := []string{
			filepath.Join(ds, "patches", strings.Repeat("b", 64)+".parquet"),
			filepath.Join(ds, "patches", ".part-alias.tmp"),
			filepath.Join(ds, ".CURRENT.12345678.tmp"),
		}
		for _, alias := range aliases {
			if err := os.Link(livePath, alias); err != nil {
				t.Fatalf("link %s -> %s: %v", livePath, alias, err)
			}
		}

		if err := refresh.Prune(ctx, ds, nil); err != nil {
			t.Fatalf("Prune: %v", err)
		}
		for _, alias := range aliases {
			if _, err := os.Stat(alias); err != nil {
				t.Errorf("aliased live part %s removed by Prune: %v", alias, err)
			}
		}
		if got := walkRows(t, openCurrentView(t, ds), ""); len(got) == 0 {
			t.Fatal("OpenDir after Prune returned no rows")
		}
		_ = root
	})

	t.Run("directory at live part path fails Prune before deleting anything", func(t *testing.T) {
		_, ds, versions := pruneFixture(t)
		first := initialDigest(t, ds)
		liveParts := openDataset(t, ds, first).Metadata().Manifest.Files()
		if len(liveParts) == 0 {
			t.Fatal("fixture has no live parts")
		}
		livePath := filepath.Join(ds, filepath.FromSlash(liveParts[0].Path))
		if err := os.Remove(livePath); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(livePath, 0o755); err != nil {
			t.Fatal(err)
		}

		beforeManifests := dirNames(t, filepath.Join(ds, "manifests"))
		beforePatches := dirNames(t, filepath.Join(ds, "patches"))

		if err := refresh.Prune(ctx, ds, []string{versions[0]}); !errors.Is(err, dataset.ErrUnsafeLayout) {
			t.Fatalf("Prune with a directory at a live part path: %v, want ErrUnsafeLayout", err)
		}
		if got := dirNames(t, filepath.Join(ds, "manifests")); !slices.Equal(got, beforeManifests) {
			t.Fatalf("manifests/ changed on refused Prune: got %v, want %v", got, beforeManifests)
		}
		if got := dirNames(t, filepath.Join(ds, "patches")); !slices.Equal(got, beforePatches) {
			t.Fatalf("patches/ changed on refused Prune: got %v, want %v", got, beforePatches)
		}
	})
}

// TestSetCurrentAndPruneConcurrent exercises coordinated locking between
// SetCurrent and Prune: a writer advances CURRENT while Prune runs
// concurrently, and CURRENT plus reader.OpenDir stay valid throughout.
func TestSetCurrentAndPruneConcurrent(t *testing.T) {
	ctx := context.Background()
	root, ds, initial, v1, v2 := currentFixture(t)

	if err := refresh.SetCurrent(ctx, ds, v1, ""); err != nil {
		t.Fatal(err)
	}

	// Subtest 1: Prune keeps v2 while SetCurrent cycles v1 -> v2 -> initial -> v2.
	t.Run("prune keeping target", func(t *testing.T) {
		start := make(chan struct{})
		ready := make(chan struct{}, 2)
		var wg sync.WaitGroup
		var setErr, pruneErr error

		wg.Add(2)
		go func() {
			defer wg.Done()
			ready <- struct{}{}
			<-start
			steps := [][2]string{{v2, v1}, {initial, v2}, {v2, initial}}
			for _, s := range steps {
				if err := refresh.SetCurrent(ctx, ds, s[0], s[1]); err != nil {
					setErr = err
					return
				}
			}
		}()
		go func() {
			defer wg.Done()
			ready <- struct{}{}
			<-start
			for range 6 {
				if err := refresh.Prune(ctx, ds, []string{v2}); err != nil {
					pruneErr = err
					return
				}
			}
		}()
		<-ready
		<-ready
		close(start)
		wg.Wait()

		if setErr != nil {
			t.Fatalf("SetCurrent failed: %v", setErr)
		}
		if pruneErr != nil {
			t.Fatalf("Prune failed: %v", pruneErr)
		}
		if cur, err := refresh.Current(ctx, ds); err != nil || cur != v2 {
			t.Fatalf("Current = (%q, %v), want (%q, nil)", cur, err, v2)
		}
		compareReads(t, "OpenDir after concurrent SetCurrent + Prune", reads(t, openCurrentView(t, ds), root), reads(t, openVersion(t, ds, v2), root))
	})

	// Subtest 2: Prune(nil) races with SetCurrent(v2, v1) on an unkept v2.
	// Either SetCurrent wins first (CURRENT == v2, kept by Prune), or Prune
	// wins first (v2 deleted, SetCurrent fails with fs.ErrNotExist, CURRENT == v1).
	t.Run("prune racing unkept candidate", func(t *testing.T) {
		r2, ds2, _, a, b := currentFixture(t)
		if err := refresh.SetCurrent(ctx, ds2, a, ""); err != nil {
			t.Fatal(err)
		}
		start := make(chan struct{})
		ready := make(chan struct{}, 2)
		var wg sync.WaitGroup
		var setErr, pruneErr error

		wg.Add(2)
		go func() {
			defer wg.Done()
			ready <- struct{}{}
			<-start
			setErr = refresh.SetCurrent(ctx, ds2, b, a)
		}()
		go func() {
			defer wg.Done()
			ready <- struct{}{}
			<-start
			pruneErr = refresh.Prune(ctx, ds2, nil)
		}()
		<-ready
		<-ready
		close(start)
		wg.Wait()

		if pruneErr != nil {
			t.Fatalf("Prune failed: %v", pruneErr)
		}
		cur, err := refresh.Current(ctx, ds2)
		if err != nil {
			t.Fatalf("Current: %v", err)
		}
		switch {
		case setErr == nil:
			if cur != b {
				t.Fatalf("SetCurrent succeeded but Current = %s, want %s", cur, b)
			}
		case errors.Is(setErr, fs.ErrNotExist):
			if cur != a {
				t.Fatalf("Prune removed candidate but Current = %s, want %s", cur, a)
			}
		default:
			t.Fatalf("unexpected SetCurrent error: %v", setErr)
		}
		compareReads(t, "OpenDir matches Current", reads(t, openCurrentView(t, ds2), r2), reads(t, openVersion(t, ds2, cur), r2))
	})
}

// TestPruneStopsWhenLockReplacedBeforeUnlink verifies that Prune re-checks
// lock.Verify() immediately before every unlink in removeUnnamed: if
// .swath/lock is replaced after Prune starts enumerating (including mid-loop
// or before removing a patch part), Prune fails without unlinking the
// target file or any subsequent files.
func TestPruneStopsWhenLockReplacedBeforeUnlink(t *testing.T) {
	ctx := context.Background()

	swapLockFile := func(ds string) error {
		lockPath := filepath.Join(ds, dataset.Workspace, dataset.LockName)
		replacement := filepath.Join(ds, dataset.Workspace, dataset.LockName+".new")
		if err := os.WriteFile(replacement, []byte("new-lock"), 0o644); err != nil {
			return err
		}
		return os.Rename(replacement, lockPath)
	}

	cases := []struct {
		name      string
		wantDir   string
		triggerAt int
	}{
		{name: "before first manifest unlink", wantDir: "manifests", triggerAt: 1},
		{name: "mid-loop before second manifest unlink", wantDir: "manifests", triggerAt: 2},
		{name: "before first patch unlink", wantDir: "patches", triggerAt: 1},
	}

	for _, tc := range cases {
		t.Run(tc.name, func(t *testing.T) {
			_, ds, versions := pruneFixture(t)
			v2 := versions[1]
			if err := refresh.SetCurrent(ctx, ds, v2, ""); err != nil {
				t.Fatal(err)
			}

			beforeManifests := dirNames(t, filepath.Join(ds, "manifests"))
			beforePatches := dirNames(t, filepath.Join(ds, "patches"))

			var (
				dirCalls   int
				totalAfter int
				swapped    bool
				swapErr    error
				targetDir  string
				targetName string
			)
			*refresh.BeforePruneRemove = func(dir, name string) {
				if swapped {
					totalAfter++
					return
				}
				if dir != tc.wantDir {
					return
				}
				dirCalls++
				if dirCalls == tc.triggerAt {
					swapped = true
					targetDir = dir
					targetName = name
					swapErr = swapLockFile(ds)
				}
			}
			t.Cleanup(func() { *refresh.BeforePruneRemove = nil })

			err := refresh.Prune(ctx, ds, nil)
			if swapErr != nil {
				if runtime.GOOS == "windows" {
					t.Skipf("Windows prevents replacing an open lock file: %v", swapErr)
				}
				t.Fatalf("swap .swath/lock: %v", swapErr)
			}
			if !swapped {
				t.Fatalf("hook did not engage for dir=%q triggerAt=%d", tc.wantDir, tc.triggerAt)
			}
			if err == nil {
				t.Fatalf("Prune succeeded after .swath/lock was replaced before unlinking %s/%s", targetDir, targetName)
			}
			if totalAfter != 0 {
				t.Fatalf("Prune continued to %d more removal(s) after .swath/lock was replaced", totalAfter)
			}
			targetPath := filepath.Join(ds, targetDir, targetName)
			if _, statErr := os.Lstat(targetPath); statErr != nil {
				t.Fatalf("target %s/%s was unlinked despite replaced .swath/lock: %v", targetDir, targetName, statErr)
			}
			if tc.wantDir == "manifests" && tc.triggerAt == 1 {
				if got := dirNames(t, filepath.Join(ds, "manifests")); !slices.Equal(got, beforeManifests) {
					t.Fatalf("manifests/ changed: got %v, want %v", got, beforeManifests)
				}
				if got := dirNames(t, filepath.Join(ds, "patches")); !slices.Equal(got, beforePatches) {
					t.Fatalf("patches/ changed: got %v, want %v", got, beforePatches)
				}
			}
		})
	}
}

func TestPruneWithMissingLivePart(t *testing.T) {
	root := filepath.Join(t.TempDir(), "tree")
	mk(t, root, baseTree...)
	ds := listTree(t, root)
	first := initialDigest(t, ds)
	mk(t, root, "f/new")
	prepare(t, openSource(t, root), ds, first, "f/")

	live := openDataset(t, ds, first).Metadata().Manifest.Files()
	missing := filepath.Join(ds, filepath.FromSlash(live[0].Path))
	if err := os.Remove(missing); err != nil {
		t.Fatal(err)
	}

	if err := refresh.Prune(context.Background(), ds, nil); err != nil {
		t.Fatalf("Prune with a missing live part: %v, want nil", err)
	}
	for _, dir := range []string{"manifests", "patches"} {
		if _, err := os.Lstat(filepath.Join(ds, dir)); !errors.Is(err, fs.ErrNotExist) {
			t.Errorf("%s/ after Prune: %v, want it removed", dir, err)
		}
	}
	for _, f := range live[1:] {
		if _, err := os.Stat(filepath.Join(ds, filepath.FromSlash(f.Path))); err != nil {
			t.Errorf("live part %s after Prune: %v", f.Path, err)
		}
	}
	if got := initialDigest(t, ds); got != first {
		t.Errorf("manifest.json after Prune has digest %s, want %s", got, first)
	}
}
