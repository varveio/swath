// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"context"
	"crypto/sha256"
	"encoding/hex"
	"encoding/json"
	"errors"
	"fmt"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"slices"
	"strings"
	"testing"
	"time"

	seekparquet "github.com/varveio/seekparquet/go"
)

// TestOpenDirSnapshot: manifest.json's digest opens manifest.json even when
// CURRENT points to a later snapshot; a non-current snapshot's digest opens
// manifests/<digest>.json; a digest that names no file is fs.ErrNotExist
// (wrapping CodeMissingManifest); a file whose bytes are not its name's is
// SeekParquet's CodeManifestMismatch refusal; a snapshot of another listing
// is refused as metadata; a malformed digest, a ManifestPath, and a
// SnapshotDigest are invalid requests.
func TestOpenDirSnapshot(t *testing.T) {
	ctx := context.Background()
	dir := writeDataset(t, s3Spec(), s3Rows(10))
	initial := readFile(t, filepath.Join(dir, seekparquet.ManifestName))
	initialDigest := digest(initial)
	later := writeSnapshot(t, dir, initialDigest, "2026-11-30T10:00:00Z")
	newest := writeSnapshot(t, dir, initialDigest, "2026-11-30T10:30:00Z")
	writeCurrent(t, dir, newest)

	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	for _, tc := range []struct {
		name, snap string
		want       []byte
	}{
		{"manifest.json despite CURRENT", initialDigest, initial},
		{"a non-current snapshot", later, readFile(t, filepath.Join(dir, "manifests", later+".json"))},
		{"the current snapshot", newest, readFile(t, filepath.Join(dir, "manifests", newest+".json"))},
	} {
		for _, openFn := range []struct {
			label string
			fn    func() (*Dataset, error)
		}{
			{"OpenDirSnapshot", func() (*Dataset, error) { return OpenDirSnapshot(ctx, dir, tc.snap, seekparquet.OpenOptions{}) }},
			{"OpenSnapshot", func() (*Dataset, error) {
				return OpenSnapshot(ctx, rootSource{root}, tc.snap, seekparquet.OpenOptions{})
			}},
		} {
			d, err := openFn.fn()
			if err != nil {
				t.Fatalf("%s (%s): %v", openFn.label, tc.name, err)
			}
			if got := d.Metadata().Manifest.Manifest; string(got) != string(tc.want) {
				t.Errorf("%s (%s): opened another manifest", openFn.label, tc.name)
			}
			if got := d.Metadata().Manifest.ManifestSHA256; got != tc.snap {
				t.Errorf("%s (%s): ManifestSHA256 %q, want %q", openFn.label, tc.name, got, tc.snap)
			}
			d.Close()
		}
	}

	if _, err := OpenDirSnapshot(ctx, dir, strings.Repeat("0", 64), seekparquet.OpenOptions{}); !errors.Is(err, fs.ErrNotExist) || seekparquet.RefusalCodeOf(err) != seekparquet.CodeMissingManifest {
		t.Errorf("a snapshot that is not there: %v, want fs.ErrNotExist wrapping %s", err, seekparquet.CodeMissingManifest)
	}

	tampered := writeSnapshot(t, dir, initialDigest, "2026-11-30T11:00:00Z")
	tamperedPath := filepath.Join(dir, "manifests", tampered+".json")
	if err := os.WriteFile(tamperedPath, []byte(strings.Replace(string(readFile(t, tamperedPath)), "11:00:00", "12:00:00", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDirSnapshot(ctx, dir, tampered, seekparquet.OpenOptions{}); seekparquet.RefusalCodeOf(err) != seekparquet.CodeManifestMismatch || !IsRefusal(err) {
		t.Errorf("a snapshot whose bytes changed: %v, want refusal %s", err, seekparquet.CodeManifestMismatch)
	}
	other := writeSnapshot(t, dir, strings.Repeat("a", 64), "2026-11-30T10:00:00Z")
	if _, err := OpenDirSnapshot(ctx, dir, other, seekparquet.OpenOptions{}); !errors.Is(err, ErrMetadata) {
		t.Errorf("a snapshot of another listing: %v, want ErrMetadata", err)
	}

	for _, tc := range []struct {
		name, snap string
		opt        seekparquet.OpenOptions
	}{
		{"capitals", strings.ToUpper(later), seekparquet.OpenOptions{}},
		{"short", later[1:], seekparquet.OpenOptions{}},
		{"a path", "manifests/" + later + ".json", seekparquet.OpenOptions{}},
		{"a ManifestPath", later, seekparquet.OpenOptions{ManifestPath: "manifests/" + later + ".json"}},
		{"a SnapshotDigest", later, seekparquet.OpenOptions{SnapshotDigest: later}},
	} {
		if _, err := OpenDirSnapshot(ctx, dir, tc.snap, tc.opt); !errors.Is(err, seekparquet.ErrInvalidRequest) {
			t.Errorf("OpenDirSnapshot %s: %v, want seekparquet.ErrInvalidRequest", tc.name, err)
		}
		if _, err := OpenSnapshot(ctx, rootSource{root}, tc.snap, tc.opt); !errors.Is(err, seekparquet.ErrInvalidRequest) {
			t.Errorf("OpenSnapshot %s: %v, want seekparquet.ErrInvalidRequest", tc.name, err)
		}
	}
}

// TestOpenFollowsCurrent: OpenDir and Open follow CURRENT, reading the
// snapshot's metadata and rows rather than manifest.json's, while
// OpenDirSnapshot with manifest.json's digest still reads the initial
// snapshot.
func TestOpenFollowsCurrent(t *testing.T) {
	ctx := context.Background()
	dir := writeDataset(t, s3Spec(), s3Rows(10))
	initialDigest := digest(readFile(t, filepath.Join(dir, seekparquet.ManifestName)))

	snapRows := []s3Row{
		{Key: "snap/a", Size: ptr[int64](11)},
		{Key: "snap/b", Size: ptr[int64](22)},
		{Key: "snap/c", Size: ptr[int64](33)},
	}
	const snapPublished = "2026-11-30T15:00:00Z"
	snapDigest := writeSnapshotWithRows(t, dir, initialDigest, snapPublished, snapRows)
	writeCurrent(t, dir, snapDigest)
	wantPublished, err := time.Parse(time.RFC3339, snapPublished)
	if err != nil {
		t.Fatal(err)
	}

	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()

	wantKeys := []string{"snap/a", "snap/b", "snap/c"}
	for _, tc := range []struct {
		name string
		open func() (*Dataset, error)
	}{
		{"OpenDir", func() (*Dataset, error) { return OpenDir(ctx, dir, seekparquet.OpenOptions{}) }},
		{"Open", func() (*Dataset, error) { return Open(ctx, rootSource{root}, seekparquet.OpenOptions{}) }},
	} {
		t.Run(tc.name, func(t *testing.T) {
			d, err := tc.open()
			if err != nil {
				t.Fatalf("%s: %v", tc.name, err)
			}
			defer d.Close()

			meta := d.Metadata()
			if meta.Manifest.ManifestSHA256 != snapDigest {
				t.Errorf("ManifestSHA256 = %q, want %q", meta.Manifest.ManifestSHA256, snapDigest)
			}
			if meta.InitialManifestSHA256 == nil || *meta.InitialManifestSHA256 != initialDigest {
				t.Errorf("InitialManifestSHA256 = %v, want %q", meta.InitialManifestSHA256, initialDigest)
			}
			if meta.PublishedAt == nil || !meta.PublishedAt.Equal(wantPublished) {
				t.Errorf("PublishedAt = %v, want %v", meta.PublishedAt, wantPublished)
			}
			if err := d.CheckSchema(ctx); err != nil {
				t.Fatalf("CheckSchema: %v", err)
			}
			if got := scanKeys(t, d); !slices.Equal(got, wantKeys) {
				t.Errorf("keys = %v, want %v", got, wantKeys)
			}
		})
	}

	// OpenDirSnapshot at manifest.json's digest still sees the original 10 rows.
	orig, err := OpenDirSnapshot(ctx, dir, initialDigest, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenDirSnapshot initial: %v", err)
	}
	defer orig.Close()
	if got := scanKeys(t, orig); len(got) != 10 {
		t.Errorf("initial snapshot keys = %d, want 10", len(got))
	}
}

// TestOpenDirRefusesBadCurrent: a malformed CURRENT, a missing snapshot
// named by CURRENT, a tampered snapshot named by CURRENT, a directory at
// CURRENT, and a symbolic link at CURRENT (dangling or pointing to a regular
// file) are refused without falling back to manifest.json.
func TestOpenDirRefusesBadCurrent(t *testing.T) {
	ctx := context.Background()

	for _, tc := range []struct {
		name    string
		content string
	}{
		{"empty", ""},
		{"no newline", strings.Repeat("a", 64)},
		{"uppercase", strings.Repeat("A", 64) + "\n"},
		{"short", strings.Repeat("a", 63) + "\n"},
		{"garbage", "not-a-digest\n"},
	} {
		t.Run("malformed/"+tc.name, func(t *testing.T) {
			dir := writeDataset(t, s3Spec(), s3Rows(3))
			if err := os.WriteFile(filepath.Join(dir, seekparquet.CurrentName), []byte(tc.content), 0o644); err != nil {
				t.Fatal(err)
			}
			d, err := OpenDir(ctx, dir, seekparquet.OpenOptions{})
			if d != nil {
				d.Close()
			}
			if seekparquet.RefusalCodeOf(err) != seekparquet.CodeInvalidCurrent || !IsRefusal(err) {
				t.Errorf("OpenDir: %v, want refusal %s", err, seekparquet.CodeInvalidCurrent)
			}
		})
	}

	t.Run("missing snapshot", func(t *testing.T) {
		dir := writeDataset(t, s3Spec(), s3Rows(3))
		writeCurrent(t, dir, strings.Repeat("0", 64))
		d, err := OpenDir(ctx, dir, seekparquet.OpenOptions{})
		if d != nil {
			d.Close()
		}
		if seekparquet.RefusalCodeOf(err) != seekparquet.CodeMissingManifest || !IsRefusal(err) {
			t.Errorf("OpenDir: %v, want refusal %s", err, seekparquet.CodeMissingManifest)
		}
	})

	t.Run("tampered snapshot", func(t *testing.T) {
		dir := writeDataset(t, s3Spec(), s3Rows(3))
		initialDigest := digest(readFile(t, filepath.Join(dir, seekparquet.ManifestName)))
		snap := writeSnapshot(t, dir, initialDigest, "2026-11-30T11:00:00Z")
		writeCurrent(t, dir, snap)
		snapPath := filepath.Join(dir, "manifests", snap+".json")
		if err := os.WriteFile(snapPath, []byte(strings.Replace(string(readFile(t, snapPath)), "11:00:00", "12:00:00", 1)), 0o644); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(ctx, dir, seekparquet.OpenOptions{})
		if d != nil {
			d.Close()
		}
		if seekparquet.RefusalCodeOf(err) != seekparquet.CodeManifestMismatch || !IsRefusal(err) {
			t.Errorf("OpenDir: %v, want refusal %s", err, seekparquet.CodeManifestMismatch)
		}
	})

	t.Run("directory at CURRENT", func(t *testing.T) {
		dir := writeDataset(t, s3Spec(), s3Rows(3))
		if err := os.Mkdir(filepath.Join(dir, seekparquet.CurrentName), 0o755); err != nil {
			t.Fatal(err)
		}
		d, err := OpenDir(ctx, dir, seekparquet.OpenOptions{})
		if d != nil {
			d.Close()
		}
		// OpenDir opens CURRENT through rootSource's single rooted no-follow
		// open (eliminating any Lstat-to-Open TOCTOU window) and classifies
		// every non-regular CURRENT entry as a KindMetadata refusal.
		if !errors.Is(err, ErrMetadata) || !IsRefusal(err) {
			t.Errorf("OpenDir: %v, want refusal ErrMetadata", err)
		}
		if errors.Is(err, fs.ErrNotExist) {
			t.Errorf("OpenDir with directory at CURRENT wrapped fs.ErrNotExist: %v", err)
		}

		// rootSource must not report a directory at CURRENT as fs.ErrNotExist,
		// so Open never falls back to manifest.json.
		root, err := os.OpenRoot(dir)
		if err != nil {
			t.Fatal(err)
		}
		defer root.Close()
		d, err = Open(ctx, rootSource{root}, seekparquet.OpenOptions{})
		if d != nil {
			d.Close()
		}
		if err == nil {
			t.Fatalf("Open with directory at CURRENT succeeded; fell back to manifest.json")
		}
		if errors.Is(err, fs.ErrNotExist) {
			t.Errorf("Open with directory at CURRENT wrapped fs.ErrNotExist: %v", err)
		}
	})

	for _, tc := range []struct {
		name  string
		setup func(t *testing.T, dir string)
	}{
		{
			name: "dangling symlink at CURRENT",
			setup: func(t *testing.T, dir string) {
				if err := os.Symlink("no-such-target", filepath.Join(dir, seekparquet.CurrentName)); err != nil {
					if runtime.GOOS == "windows" {
						t.Skip("no symbolic links here:", err)
					}
					t.Fatal(err)
				}
			},
		},
		{
			name: "symlink to regular file at CURRENT",
			setup: func(t *testing.T, dir string) {
				initialDigest := digest(readFile(t, filepath.Join(dir, seekparquet.ManifestName)))
				snap := writeSnapshot(t, dir, initialDigest, "2026-11-30T11:00:00Z")
				if err := os.WriteFile(filepath.Join(dir, "current.target"), []byte(snap+"\n"), 0o644); err != nil {
					t.Fatal(err)
				}
				if err := os.Symlink("current.target", filepath.Join(dir, seekparquet.CurrentName)); err != nil {
					if runtime.GOOS == "windows" {
						t.Skip("no symbolic links here:", err)
					}
					t.Fatal(err)
				}
			},
		},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := writeDataset(t, s3Spec(), s3Rows(3))
			tc.setup(t, dir)

			d, err := OpenDir(ctx, dir, seekparquet.OpenOptions{})
			if d != nil {
				d.Close()
			}
			if !errors.Is(err, ErrMetadata) || !IsRefusal(err) {
				t.Errorf("OpenDir: %v, want refusal ErrMetadata", err)
			}

			root, err := os.OpenRoot(dir)
			if err != nil {
				t.Fatal(err)
			}
			defer root.Close()
			d, err = Open(ctx, rootSource{root}, seekparquet.OpenOptions{})
			if d != nil {
				d.Close()
			}
			if err == nil {
				t.Fatalf("Open with %s succeeded; must not follow symlink or fall back to manifest.json", tc.name)
			}
			if errors.Is(err, fs.ErrNotExist) {
				t.Errorf("Open with %s wrapped fs.ErrNotExist: %v", tc.name, err)
			}
		})
	}
}

// TestOpenSnapshotMissingManifestJSON: an existing directory with no
// manifest.json is fs.ErrNotExist (wrapping CodeNoManifest) for
// OpenDirSnapshot and OpenSnapshot alike, as a missing later snapshot's
// manifest is.
func TestOpenSnapshotMissingManifestJSON(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	snap := strings.Repeat("0", 64)

	if _, err := OpenDirSnapshot(ctx, dir, snap, seekparquet.OpenOptions{}); !errors.Is(err, fs.ErrNotExist) || seekparquet.RefusalCodeOf(err) != seekparquet.CodeNoManifest {
		t.Errorf("OpenDirSnapshot: %v, want fs.ErrNotExist wrapping %s", err, seekparquet.CodeNoManifest)
	}

	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if _, err := OpenSnapshot(ctx, rootSource{root}, snap, seekparquet.OpenOptions{}); !errors.Is(err, fs.ErrNotExist) || seekparquet.RefusalCodeOf(err) != seekparquet.CodeNoManifest {
		t.Errorf("OpenSnapshot: %v, want fs.ErrNotExist wrapping %s", err, seekparquet.CodeNoManifest)
	}
}

// TestOpenDirSnapshotRefusesLineageOnManifestJSON: a later snapshot copied
// over manifest.json is not a first snapshot, so OpenDirSnapshot refuses it
// as metadata at its own digest and at any other; Open still opens it, as
// the manifest it is pointed at.
func TestOpenDirSnapshotRefusesLineageOnManifestJSON(t *testing.T) {
	ctx := context.Background()
	dir := writeDataset(t, s3Spec(), s3Rows(10))
	initial := readFile(t, filepath.Join(dir, seekparquet.ManifestName))
	later := writeSnapshot(t, dir, digest(initial), "2026-11-30T10:00:00Z")
	sibling := writeSnapshot(t, dir, digest(initial), "2026-11-30T11:00:00Z")
	copied := readFile(t, filepath.Join(dir, "manifests", later+".json"))
	if err := os.WriteFile(filepath.Join(dir, seekparquet.ManifestName), copied, 0o644); err != nil {
		t.Fatal(err)
	}

	for _, snap := range []string{later, sibling} {
		d, err := OpenDirSnapshot(ctx, dir, snap, seekparquet.OpenOptions{})
		if !errors.Is(err, ErrMetadata) {
			t.Errorf("snapshot %s with a later snapshot as manifest.json: %v, want ErrMetadata", snap, err)
		}
		if d != nil {
			d.Close()
		}
	}

	d, err := OpenDir(ctx, dir, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatalf("OpenDir: %v", err)
	}
	defer d.Close()
	if i := d.Metadata().InitialManifestSHA256; i == nil || *i != digest(initial) {
		t.Errorf("OpenDir read initial_manifest_sha256 %v, want %s", i, digest(initial))
	}
}

// TestOpenDirSnapshotHoldsItsDirectory: a directory replaced at its path
// between OpenDirSnapshot's reads of manifest.json and of the later
// snapshot's manifest is not read: the snapshot, and its parts, come from
// the directory OpenDirSnapshot opened, held until Close. On Windows the
// replacement cannot happen: a directory held open cannot be renamed, and
// the test checks that refusal instead.
func TestOpenDirSnapshotHoldsItsDirectory(t *testing.T) {
	ctx := context.Background()
	dir := writeDataset(t, s3Spec(), s3Rows(10))
	later := writeSnapshot(t, dir, digest(readFile(t, filepath.Join(dir, seekparquet.ManifestName))), "2026-11-30T10:00:00Z")
	moved := 0
	afterInitial = func() {
		moved++
		err := os.Rename(dir, dir+".moved")
		if runtime.GOOS == "windows" {
			if err == nil {
				t.Error("Windows renamed a directory OpenDirSnapshot holds open")
			}
			return
		}
		if err != nil {
			t.Fatal(err)
		}
		if err := os.Mkdir(dir, 0o755); err != nil {
			t.Fatal(err)
		}
	}
	defer func() { afterInitial = nil }()

	d, err := OpenDirSnapshot(ctx, dir, later, seekparquet.OpenOptions{})
	if moved != 1 {
		t.Fatalf("the directory was replaced %d times, want once", moved)
	}
	if err != nil {
		t.Fatalf("a directory replaced at its path: %v", err)
	}
	defer d.Close()
	if err := d.CheckSchema(ctx); err != nil {
		t.Errorf("reading the parts after the replacement: %v", err)
	}
}

// writeSnapshot writes a later snapshot of the dataset in dir: manifest.json
// with initial as its initial_manifest_sha256 and publishedAt as its
// published_at, at manifests/<digest>.json, and returns its digest.
func writeSnapshot(t *testing.T, dir, initial, publishedAt string) string {
	t.Helper()
	m, err := seekparquet.ParseManifest(readFile(t, filepath.Join(dir, seekparquet.ManifestName)), seekparquet.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	return writeManifestSnapshot(t, dir, m, initial, publishedAt)
}

// writeSnapshotWithRows writes rows as a new snapshot in dir: its parts are
// copied under data/snap-*, and its manifest (with initial_manifest_sha256
// and published_at) is written to manifests/<digest>.json.
func writeSnapshotWithRows(t *testing.T, dir, initial, publishedAt string, rows []s3Row) string {
	t.Helper()
	srcDir := writeDataset(t, s3Spec(), rows)
	m, err := seekparquet.ParseManifest(readFile(t, filepath.Join(srcDir, seekparquet.ManifestName)), seekparquet.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	copied := map[string]string{}
	for i := range m.Parts {
		oldPath := m.Parts[i].File.Path
		newPath, ok := copied[oldPath]
		if !ok {
			newPath = fmt.Sprintf("data/snap-%05d.parquet", len(copied))
			if err := os.MkdirAll(filepath.Join(dir, "data"), 0o755); err != nil {
				t.Fatal(err)
			}
			if err := os.WriteFile(filepath.Join(dir, filepath.FromSlash(newPath)), readFile(t, filepath.Join(srcDir, filepath.FromSlash(oldPath))), 0o644); err != nil {
				t.Fatal(err)
			}
			copied[oldPath] = newPath
		}
		m.Parts[i].File.Path = newPath
	}
	return writeManifestSnapshot(t, dir, m, initial, publishedAt)
}

func writeManifestSnapshot(t *testing.T, dir string, m seekparquet.Manifest, initial, publishedAt string) string {
	t.Helper()
	var ext map[string]map[string]any
	if err := json.Unmarshal(m.Extensions, &ext); err != nil {
		t.Fatal(err)
	}
	ext[Extension]["initial_manifest_sha256"] = initial
	ext[Extension]["published_at"] = publishedAt
	var err error
	if m.Extensions, err = json.Marshal(ext); err != nil {
		t.Fatal(err)
	}
	b, err := seekparquet.MarshalManifest(m)
	if err != nil {
		t.Fatal(err)
	}
	if err := os.MkdirAll(filepath.Join(dir, "manifests"), 0o755); err != nil {
		t.Fatal(err)
	}
	sum := digest(b)
	if err := os.WriteFile(filepath.Join(dir, "manifests", sum+".json"), b, 0o644); err != nil {
		t.Fatal(err)
	}
	return sum
}

func writeCurrent(t *testing.T, dir, snapDigest string) {
	t.Helper()
	if err := os.WriteFile(filepath.Join(dir, seekparquet.CurrentName), []byte(snapDigest+"\n"), 0o644); err != nil {
		t.Fatal(err)
	}
}

func scanKeys(t *testing.T, d *Dataset) []string {
	t.Helper()
	rows, err := d.SeekParquet().Rows(context.Background(), seekparquet.Query{Limit: 100}, nil)
	if err != nil {
		t.Fatal(err)
	}
	keys := make([]string, len(rows))
	for i, row := range rows {
		keys[i] = string(row.Key)
	}
	return keys
}

func digest(b []byte) string {
	sum := sha256.Sum256(b)
	return hex.EncodeToString(sum[:])
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}

// TestLocalTailRead: opening a local directory, at its current snapshot or
// at a named one, reads 64 KiB of a part's end, and its head, to check it,
// unless the caller asks for another tail; a Source keeps SeekParquet's own
// default, here the whole part.
func TestLocalTailRead(t *testing.T) {
	ctx := context.Background()
	dir := writeDataset(t, s3Spec(), s3Rows(20_000))
	snap := digest(readFile(t, filepath.Join(dir, seekparquet.ManifestName)))
	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	asked := seekparquet.OpenOptions{Read: seekparquet.ReadPolicy{MetadataPrefetchBytes: 100 << 10}}
	for _, tc := range []struct {
		name string
		open func() (*Dataset, error)
		want int64 // of the part's end; 0: the whole part
	}{
		{"OpenDir", func() (*Dataset, error) { return OpenDir(ctx, dir, seekparquet.OpenOptions{}) }, 64 << 10},
		{"OpenDirSnapshot", func() (*Dataset, error) { return OpenDirSnapshot(ctx, dir, snap, seekparquet.OpenOptions{}) }, 64 << 10},
		{"OpenDirSnapshot of another tail", func() (*Dataset, error) { return OpenDirSnapshot(ctx, dir, snap, asked) }, 100 << 10},
		{"OpenSnapshot", func() (*Dataset, error) {
			return OpenSnapshot(ctx, rootSource{root}, snap, seekparquet.OpenOptions{})
		}, 0},
	} {
		d, err := tc.open()
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		part := d.Metadata().Manifest.Parts[0].File
		if part.Bytes <= 100<<10 || part.Bytes > 2<<20 {
			t.Fatalf("a part of %d bytes, want one past the tails asked for and within SeekParquet's 2 MiB", part.Bytes)
		}
		want := tc.want + 4 // the head's magic
		if tc.want == 0 {
			want = part.Bytes
		}
		var st seekparquet.ReadStats
		if _, err := d.SeekParquet().Columns(ctx, 0, &st); err != nil || st.SourceBytes != want {
			t.Errorf("%s: checking a part of %d bytes read %d, %v; want %d", tc.name, part.Bytes, st.SourceBytes, err, want)
		}
		d.Close()
	}
}
