// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package command

import (
	"bytes"
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"io"
	"net/http/httptest"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/internal/dataset"
	"github.com/varveio/swath/internal/source/s3/s3test"
	"github.com/varveio/swath/internal/textout"
	"github.com/varveio/swath/objfile/s3/s3fake"
)

// snapshotFixture writes a local dataset into ds with initial files
// a/one (10 B), b/two (20 B), c/three (30 B), then builds a later
// snapshot in manifests/<sha>.json and patches/<sha>.parquet that replaces
// b/ with b/updated1 (100 B), b/updated2 (200 B) and adds z/four (40 B)
// (slicing data/part-00000.parquet into two entries around patches/<sha>.parquet
// and shifting the key range from "a/".."c/three" to "a/".."z/four"), and
// installs CURRENT pointing to it. It returns the dataset dir, initial
// manifest digest, current snapshot digest, and total Parquet bytes across
// the 2 distinct files of the current snapshot.
func snapshotFixture(t *testing.T) (ds, initialDigest, snapDigest string, wantParquetBytes int64) {
	t.Helper()
	ctx := context.Background()

	writeFiles := func(root string, files map[string]int) {
		for rel, n := range files {
			p := filepath.Join(root, filepath.FromSlash(rel))
			if err := os.MkdirAll(filepath.Dir(p), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(p, bytes.Repeat([]byte("x"), n), 0o644); err != nil {
				t.Fatal(err)
			}
		}
	}

	root1 := t.TempDir()
	writeFiles(root1, map[string]int{
		"a/one":   10,
		"b/two":   20,
		"c/three": 30,
	})
	ds = filepath.Join(t.TempDir(), "ds")
	if err := run(ctx, []string{root1, "-o", ds, "--no-stats"}, io.Discard, false); err != nil {
		t.Fatalf("initial list: %v", err)
	}
	rawInit, err := os.ReadFile(filepath.Join(ds, dataset.ManifestName))
	if err != nil {
		t.Fatal(err)
	}
	initialSum := sha256.Sum256(rawInit)
	initialDigest = hex.EncodeToString(initialSum[:])

	// List replacement subtrees into temporary datasets so their parts have
	// exact swath/local-entries/v1 schema and stamps, then copy the part
	// files into ds/patches/<sha256>.parquet.
	rootB := t.TempDir()
	writeFiles(rootB, map[string]int{
		"b/updated1": 100,
		"b/updated2": 200,
	})
	patchBDir := filepath.Join(t.TempDir(), "patch-b")
	if err := run(ctx, []string{rootB, "-o", patchBDir, "--no-stats"}, io.Discard, false); err != nil {
		t.Fatalf("patch-b list: %v", err)
	}
	rootZ := t.TempDir()
	writeFiles(rootZ, map[string]int{
		"z/four": 40,
	})
	patchZDir := filepath.Join(t.TempDir(), "patch-z")
	if err := run(ctx, []string{rootZ, "-o", patchZDir, "--no-stats"}, io.Discard, false); err != nil {
		t.Fatalf("patch-z list: %v", err)
	}

	installPatch := func(srcDir string) (rel, sumHex string, size int64) {
		b, err := os.ReadFile(filepath.Join(srcDir, dataset.DataDir, dataset.PartName(0)))
		if err != nil {
			t.Fatal(err)
		}
		sum := sha256.Sum256(b)
		sumHex = hex.EncodeToString(sum[:])
		if err := os.MkdirAll(filepath.Join(ds, dataset.PatchesDir), 0o755); err != nil {
			t.Fatal(err)
		}
		rel = dataset.PatchesDir + "/" + sumHex + ".parquet"
		if err := os.WriteFile(filepath.Join(ds, filepath.FromSlash(rel)), b, 0o644); err != nil {
			t.Fatal(err)
		}
		return rel, sumHex, int64(len(b))
	}
	patchBPath, patchBSHA, patchBBytes := installPatch(patchBDir)
	patchZPath, patchZSHA, patchZBytes := installPatch(patchZDir)

	origInfo, err := os.Stat(filepath.Join(ds, dataset.DataDir, dataset.PartName(0)))
	if err != nil {
		t.Fatal(err)
	}
	wantParquetBytes = origInfo.Size() + patchBBytes + patchZBytes

	d, err := seekparquet.OpenDir(ctx, ds, seekparquet.OpenOptions{Limits: dataset.ManifestLimits})
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}
	replaced, err := d.ReplaceSpans(ctx,
		[]seekparquet.Span{
			{Start: []byte("b/"), End: []byte("b0")},
			{Start: []byte("z/"), End: []byte("z0")},
		},
		[]seekparquet.Replacement{
			{Path: patchBPath, SHA256: patchBSHA},
			{Path: patchZPath, SHA256: patchZSHA},
		},
		nil,
	)
	if cerr := d.Close(); err == nil {
		err = cerr
	}
	if err != nil {
		t.Fatalf("ReplaceSpans: %v", err)
	}
	// Verify ReplaceSpans actually sliced data/part-00000.parquet into 2
	// entries around patchB, plus patchZ = 4 entries over 3 distinct files.
	if len(replaced.Parts) != 4 || len(replaced.Files()) != 3 {
		t.Fatalf("replaced parts = %d, files = %d; want 4 entries over 3 files", len(replaced.Parts), len(replaced.Files()))
	}

	// Update extensions.swath as a refreshed snapshot does: set
	// initial_manifest_sha256, drop committed_object_bytes.
	var ext map[string]map[string]any
	if err := json.Unmarshal(replaced.Extensions, &ext); err != nil {
		t.Fatal(err)
	}
	ext[dataset.Extension]["initial_manifest_sha256"] = initialDigest
	delete(ext[dataset.Extension], "committed_object_bytes")
	if replaced.Extensions, err = json.Marshal(ext); err != nil {
		t.Fatal(err)
	}

	rawSnap, err := seekparquet.MarshalManifest(replaced)
	if err != nil {
		t.Fatalf("MarshalManifest: %v", err)
	}
	snapSum := sha256.Sum256(rawSnap)
	snapDigest = hex.EncodeToString(snapSum[:])
	if err := os.MkdirAll(filepath.Join(ds, dataset.ManifestsDir), 0o755); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ds, dataset.ManifestsDir, snapDigest+".json"), rawSnap, 0o644); err != nil {
		t.Fatal(err)
	}
	if err := os.WriteFile(filepath.Join(ds, dataset.CurrentName), []byte(snapDigest+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	return ds, initialDigest, snapDigest, wantParquetBytes
}

// TestShowFollowsCurrent: swath show follows CURRENT (showing the current
// snapshot's row count, key range, omitted committed object bytes, and
// deduplicated Parquet part count and bytes rather than manifest.json's),
// and refuses malformed, missing, or mismatched CURRENT without falling
// back to manifest.json (SNAPSHOT-3).
func TestShowFollowsCurrent(t *testing.T) {
	ds, _, snapDigest, wantParquetBytes := snapshotFixture(t)

	// Current snapshot: 9 entries (a/, a/one, b/, b/updated1, b/updated2,
	// c/, c/three, z/, z/four), keys "a/" .. "z/four", 3 distinct Parquet
	// files (4 manifest entries: data/part-00000.parquet sliced twice +
	// 2 patch files), no committed_object_bytes.
	var shown bytes.Buffer
	if err := show([]string{ds}, &shown); err != nil {
		t.Fatalf("show: %v", err)
	}
	out := shown.String()
	wantContents := `  contents  9 entries; keys "a/" .. "z/four"`
	wantStorage := "  storage   3 parts, " + textout.Size(wantParquetBytes) + " of Parquet (schema swath/local-entries/v1)"
	if !strings.Contains(out, wantContents+"\n") {
		t.Errorf("show contents mismatch:\n%s\nwant line:\n%s", out, wantContents)
	}
	if !strings.Contains(out, wantStorage+"\n") {
		t.Errorf("show storage mismatch:\n%s\nwant line:\n%s", out, wantStorage)
	}

	// Verbose mode reports the snapshot's draft revision (2 for sliced parts).
	var verbose bytes.Buffer
	if err := show([]string{ds, "-v"}, &verbose); err != nil {
		t.Fatalf("show -v: %v", err)
	}
	if !strings.Contains(verbose.String(), "(SeekParquet format 0 draft 2, schema swath/local-entries/v1") {
		t.Errorf("show -v missing draft 2:\n%s", verbose.String())
	}

	// SNAPSHOT-3: malformed CURRENT, missing snapshot, tampered snapshot,
	// and a directory at CURRENT are all refused without falling back to
	// manifest.json.
	curPath := filepath.Join(ds, dataset.CurrentName)
	snapPath := filepath.Join(ds, dataset.ManifestsDir, snapDigest+".json")
	snapBytes, err := os.ReadFile(snapPath)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("malformed CURRENT", func(t *testing.T) {
		if err := os.WriteFile(curPath, []byte("not-a-digest\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		err := show([]string{ds}, &buf)
		if seekparquet.RefusalCodeOf(err) != seekparquet.CodeInvalidCurrent {
			t.Fatalf("show err = %v (code %q), want %q\nstdout:\n%s", err, seekparquet.RefusalCodeOf(err), seekparquet.CodeInvalidCurrent, buf.String())
		}
	})

	t.Run("missing snapshot", func(t *testing.T) {
		if err := os.WriteFile(curPath, []byte(strings.Repeat("0", 64)+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		var buf bytes.Buffer
		err := show([]string{ds}, &buf)
		if seekparquet.RefusalCodeOf(err) != seekparquet.CodeMissingManifest {
			t.Fatalf("show err = %v (code %q), want %q\nstdout:\n%s", err, seekparquet.RefusalCodeOf(err), seekparquet.CodeMissingManifest, buf.String())
		}
	})

	t.Run("tampered snapshot", func(t *testing.T) {
		if err := os.WriteFile(curPath, []byte(snapDigest+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		tampered := append(bytes.Clone(snapBytes), ' ')
		if err := os.WriteFile(snapPath, tampered, 0o644); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.WriteFile(snapPath, snapBytes, 0o644) })
		var buf bytes.Buffer
		err := show([]string{ds}, &buf)
		if seekparquet.RefusalCodeOf(err) != seekparquet.CodeManifestMismatch {
			t.Fatalf("show err = %v (code %q), want %q\nstdout:\n%s", err, seekparquet.RefusalCodeOf(err), seekparquet.CodeManifestMismatch, buf.String())
		}
	})

	t.Run("directory at CURRENT", func(t *testing.T) {
		if err := os.Remove(curPath); err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(curPath, 0o755); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.RemoveAll(curPath) })
		var buf bytes.Buffer
		err := show([]string{ds}, &buf)
		if !errors.Is(err, dataset.ErrUnsafeLayout) {
			t.Fatalf("show err = %v, want %v\nstdout:\n%s", err, dataset.ErrUnsafeLayout, buf.String())
		}
		if buf.Len() != 0 {
			t.Fatalf("show wrote output on refused CURRENT directory:\n%s", buf.String())
		}
	})

	t.Run("dangling symlink at CURRENT", func(t *testing.T) {
		_ = os.RemoveAll(curPath)
		if err := os.Symlink("does-not-exist", curPath); err != nil {
			if runtime.GOOS == "windows" {
				t.Skipf("symlink: %v", err)
			}
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Remove(curPath) })
		var buf bytes.Buffer
		err := show([]string{ds}, &buf)
		if !errors.Is(err, dataset.ErrUnsafeLayout) || !strings.Contains(err.Error(), "symbolic link") {
			t.Fatalf("show err = %v, want %v mentioning symbolic link\nstdout:\n%s", err, dataset.ErrUnsafeLayout, buf.String())
		}
		if buf.Len() != 0 {
			t.Fatalf("show wrote output on refused dangling CURRENT symlink:\n%s", buf.String())
		}
	})

	t.Run("symlink to file at CURRENT", func(t *testing.T) {
		_ = os.RemoveAll(curPath)
		target := filepath.Join(t.TempDir(), "pointer")
		if err := os.WriteFile(target, []byte(snapDigest+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.Symlink(target, curPath); err != nil {
			if runtime.GOOS == "windows" {
				t.Skipf("symlink: %v", err)
			}
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.Remove(curPath) })
		var buf bytes.Buffer
		err := show([]string{ds}, &buf)
		if !errors.Is(err, dataset.ErrUnsafeLayout) || !strings.Contains(err.Error(), "symbolic link") {
			t.Fatalf("show err = %v, want %v mentioning symbolic link\nstdout:\n%s", err, dataset.ErrUnsafeLayout, buf.String())
		}
		if buf.Len() != 0 {
			t.Fatalf("show wrote output on refused CURRENT symlink:\n%s", buf.String())
		}
	})
}

// TestShowRemoteWorkDirIgnoresStrayCurrent: a stray local CURRENT file in a
// bucket dataset's work directory must not shadow the bucket commit record
// when running swath show.
func TestShowRemoteWorkDirIgnoresStrayCurrent(t *testing.T) {
	captureStderr(t)
	s3test.NoCredentials(t)
	awsProfiles(t, "output")
	src := httptest.NewServer(s3test.Handler(s3test.Backend(t, s3test.Keys(3, 7))))
	t.Cleanup(src.Close)
	dst := httptest.NewServer(s3fake.New("out"))
	t.Cleanup(dst.Close)
	work := filepath.Join(t.TempDir(), "work dir")
	if err := dispatch(context.Background(), []string{"list", "s3://bkt", "--endpoint-url", src.URL, "--s3-path-style", "--anonymous",
		"-o", "s3://out/inv", "--work-dir", work, "--output-endpoint-url", dst.URL, "--output-s3-profile", "output", "--output-s3-region", "us-east-1", "--no-stats"}, io.Discard); err != nil {
		t.Fatalf("list: %v", err)
	}
	if err := os.WriteFile(filepath.Join(work, dataset.CurrentName), []byte("operator note\n"), 0o644); err != nil {
		t.Fatal(err)
	}
	var shown bytes.Buffer
	if err := show([]string{work}, &shown); err != nil {
		t.Fatalf("show with stray CURRENT: %v", err)
	}
	lines := strings.Split(strings.TrimSuffix(shown.String(), "\n"), "\n")
	if len(lines) != 7 || lines[0] != "s3://out/inv/ at "+dst.URL+": complete" || !strings.HasPrefix(lines[1], "  source    s3://bkt") ||
		!strings.HasPrefix(lines[3], "  contents  3 objects, ") || lines[6] != "committed from the work directory "+work+" (finalized)" {
		t.Fatalf("show with stray CURRENT:\n%s", shown.String())
	}
}

// TestDuFromDatasetFollowsCurrent: swath du --from-dataset follows CURRENT,
// totaling the current snapshot's rows rather than manifest.json's, and
// refuses a corrupt, missing, or mismatched CURRENT (SNAPSHOT-3).
func TestDuFromDatasetFollowsCurrent(t *testing.T) {
	captureStderr(t)
	ds, _, snapDigest, _ := snapshotFixture(t)

	// Current snapshot files: a/one (10), b/updated1 (100), b/updated2 (200),
	// c/three (30), z/four (40) = 5 files, 380 bytes (initial had 3 files, 60 bytes).
	out, err := duRun(t, "--from-dataset", ds, "-d", "1", "--apparent-size", "--format", "tsv")
	if err != nil {
		t.Fatalf("du --from-dataset: %v", err)
	}
	rows := duTSV(t, out)
	got := map[string]string{}
	for _, r := range rows {
		got[r["prefix"]] = r["objects"] + ":" + r["size"]
	}
	want := map[string]string{
		"":   "5:380",
		"a/": "1:10",
		"b/": "2:300",
		"c/": "1:30",
		"z/": "1:40",
	}
	if len(got) != len(want) {
		t.Fatalf("rows = %v, want %v\n%s", got, want, out)
	}
	for k, w := range want {
		if got[k] != w {
			t.Errorf("prefix %q = %q, want %q", k, got[k], w)
		}
	}

	curPath := filepath.Join(ds, dataset.CurrentName)
	snapPath := filepath.Join(ds, dataset.ManifestsDir, snapDigest+".json")
	snapBytes, err := os.ReadFile(snapPath)
	if err != nil {
		t.Fatal(err)
	}

	t.Run("malformed CURRENT", func(t *testing.T) {
		if err := os.WriteFile(curPath, []byte("bad\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := duRun(t, "--from-dataset", ds, "--format", "tsv"); seekparquet.RefusalCodeOf(err) != seekparquet.CodeInvalidCurrent {
			t.Fatalf("du err = %v (code %q), want %q", err, seekparquet.RefusalCodeOf(err), seekparquet.CodeInvalidCurrent)
		}
	})

	t.Run("missing snapshot", func(t *testing.T) {
		if err := os.WriteFile(curPath, []byte(strings.Repeat("0", 64)+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if _, err := duRun(t, "--from-dataset", ds, "--format", "tsv"); seekparquet.RefusalCodeOf(err) != seekparquet.CodeMissingManifest {
			t.Fatalf("du err = %v (code %q), want %q", err, seekparquet.RefusalCodeOf(err), seekparquet.CodeMissingManifest)
		}
	})

	t.Run("tampered snapshot", func(t *testing.T) {
		if err := os.WriteFile(curPath, []byte(snapDigest+"\n"), 0o644); err != nil {
			t.Fatal(err)
		}
		if err := os.WriteFile(snapPath, append(bytes.Clone(snapBytes), ' '), 0o644); err != nil {
			t.Fatal(err)
		}
		t.Cleanup(func() { _ = os.WriteFile(snapPath, snapBytes, 0o644) })
		if _, err := duRun(t, "--from-dataset", ds, "--format", "tsv"); seekparquet.RefusalCodeOf(err) != seekparquet.CodeManifestMismatch {
			t.Fatalf("du err = %v (code %q), want %q", err, seekparquet.RefusalCodeOf(err), seekparquet.CodeManifestMismatch)
		}
	})
}

// TestListOverwriteReplacesSnapshotDataset: swath list --overwrite on a
// dataset directory that has CURRENT, manifests/, and patches/ cleanly
// replaces it so the new dataset is read without being hijacked by the
// previous CURRENT pointer.
func TestListOverwriteReplacesSnapshotDataset(t *testing.T) {
	captureStderr(t)
	ctx := context.Background()
	ds, _, _, _ := snapshotFixture(t)

	freshRoot := t.TempDir()
	if err := os.WriteFile(filepath.Join(freshRoot, "fresh.txt"), []byte("hello world"), 0o644); err != nil {
		t.Fatal(err)
	}
	if err := run(ctx, []string{"--overwrite", "-o", ds, "--no-stats", freshRoot}, io.Discard, false); err != nil {
		t.Fatalf("list --overwrite: %v", err)
	}

	for _, gone := range []string{dataset.CurrentName, dataset.ManifestsDir, dataset.PatchesDir} {
		if _, err := os.Lstat(filepath.Join(ds, gone)); !errors.Is(err, os.ErrNotExist) {
			t.Errorf("%s still exists after --overwrite: %v", gone, err)
		}
	}

	var shown bytes.Buffer
	if err := show([]string{ds}, &shown); err != nil {
		t.Fatalf("show after overwrite: %v", err)
	}
	if !strings.Contains(shown.String(), `1 entry, 11 B; keys "fresh.txt" .. "fresh.txt"`) {
		t.Errorf("show after overwrite:\n%s", shown.String())
	}

	out, err := duRun(t, "--from-dataset", ds, "--apparent-size", "--format", "tsv")
	if err != nil {
		t.Fatalf("du --from-dataset after overwrite: %v", err)
	}
	rows := duTSV(t, out)
	if len(rows) != 1 || rows[0]["objects"] != "1" || rows[0]["size"] != "11" {
		t.Fatalf("du after overwrite:\n%s", out)
	}
}
