// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"context"
	"encoding/json"
	"errors"
	"io/fs"
	"os"
	"path/filepath"
	"runtime"
	"strings"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"
)

// TestOpenDirVersion: manifest.json's digest opens manifest.json; a later
// version's opens manifests/<digest>.json; a digest that names no file is
// fs.ErrNotExist; a file whose bytes are not its name's, and a version of
// another listing, are refused as metadata; a malformed digest and a
// ManifestPath are invalid requests.
func TestOpenDirVersion(t *testing.T) {
	ctx := context.Background()
	dir := writeDataset(t, s3Spec(), s3Rows(10))
	initial := readFile(t, filepath.Join(dir, seekparquet.ManifestName))
	later := writeVersion(t, dir, digest(initial), "2026-11-30T10:00:00Z")

	for _, tc := range []struct {
		name, version string
		want          []byte
	}{
		{"manifest.json", digest(initial), initial},
		{"a later version", later, readFile(t, filepath.Join(dir, "manifests", later+".json"))},
	} {
		d, err := OpenDirVersion(ctx, dir, tc.version, seekparquet.OpenOptions{})
		if err != nil {
			t.Fatalf("%s: %v", tc.name, err)
		}
		if got := d.Metadata().Manifest.Manifest; string(got) != string(tc.want) {
			t.Errorf("%s: opened another manifest", tc.name)
		}
		d.Close()
	}

	if _, err := OpenDirVersion(ctx, dir, strings.Repeat("0", 64), seekparquet.OpenOptions{}); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("a version that is not there: %v, want fs.ErrNotExist", err)
	}

	tampered := writeVersion(t, dir, digest(initial), "2026-11-30T11:00:00Z")
	path := filepath.Join(dir, "manifests", tampered+".json")
	if err := os.WriteFile(path, []byte(strings.Replace(string(readFile(t, path)), "11:00:00", "12:00:00", 1)), 0o644); err != nil {
		t.Fatal(err)
	}
	if _, err := OpenDirVersion(ctx, dir, tampered, seekparquet.OpenOptions{}); !errors.Is(err, ErrMetadata) {
		t.Errorf("a version whose bytes changed: %v, want ErrMetadata", err)
	}
	other := writeVersion(t, dir, strings.Repeat("a", 64), "2026-11-30T10:00:00Z")
	if _, err := OpenDirVersion(ctx, dir, other, seekparquet.OpenOptions{}); !errors.Is(err, ErrMetadata) {
		t.Errorf("a version of another listing: %v, want ErrMetadata", err)
	}

	for _, tc := range []struct {
		name, version string
		opt           seekparquet.OpenOptions
	}{
		{"capitals", strings.ToUpper(later), seekparquet.OpenOptions{}},
		{"short", later[1:], seekparquet.OpenOptions{}},
		{"a path", "manifests/" + later + ".json", seekparquet.OpenOptions{}},
		{"a ManifestPath", later, seekparquet.OpenOptions{ManifestPath: "manifests/" + later + ".json"}},
	} {
		if _, err := OpenDirVersion(ctx, dir, tc.version, tc.opt); !errors.Is(err, seekparquet.ErrInvalidRequest) {
			t.Errorf("%s: %v, want seekparquet.ErrInvalidRequest", tc.name, err)
		}
	}
}

// TestOpenVersionMissingManifestJSON: an existing directory with no
// manifest.json is fs.ErrNotExist for OpenDirVersion and OpenVersion
// alike, as a missing later version's manifest is.
func TestOpenVersionMissingManifestJSON(t *testing.T) {
	ctx := context.Background()
	dir := t.TempDir()
	version := strings.Repeat("0", 64)

	if _, err := OpenDirVersion(ctx, dir, version, seekparquet.OpenOptions{}); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("OpenDirVersion: %v, want fs.ErrNotExist", err)
	}

	root, err := os.OpenRoot(dir)
	if err != nil {
		t.Fatal(err)
	}
	defer root.Close()
	if _, err := OpenVersion(ctx, rootSource{root}, version, seekparquet.OpenOptions{}); !errors.Is(err, fs.ErrNotExist) {
		t.Errorf("OpenVersion: %v, want fs.ErrNotExist", err)
	}
}

// TestOpenDirVersionRefusesLineageOnManifestJSON: a later version copied
// over manifest.json is not a first version, so OpenDirVersion refuses it
// as metadata at its own digest and at any other; Open still opens it, as
// the manifest it is pointed at.
func TestOpenDirVersionRefusesLineageOnManifestJSON(t *testing.T) {
	ctx := context.Background()
	dir := writeDataset(t, s3Spec(), s3Rows(10))
	initial := readFile(t, filepath.Join(dir, seekparquet.ManifestName))
	later := writeVersion(t, dir, digest(initial), "2026-11-30T10:00:00Z")
	sibling := writeVersion(t, dir, digest(initial), "2026-11-30T11:00:00Z")
	copied := readFile(t, filepath.Join(dir, "manifests", later+".json"))
	if err := os.WriteFile(filepath.Join(dir, seekparquet.ManifestName), copied, 0o644); err != nil {
		t.Fatal(err)
	}

	for _, version := range []string{later, sibling} {
		d, err := OpenDirVersion(ctx, dir, version, seekparquet.OpenOptions{})
		if !errors.Is(err, ErrMetadata) {
			t.Errorf("version %s with a later version as manifest.json: %v, want ErrMetadata", version, err)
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

// TestOpenDirVersionHoldsItsDirectory: a directory replaced at its path
// between OpenDirVersion's reads of manifest.json and of the later
// version's manifest is not read: the version, and its parts, come from
// the directory OpenDirVersion opened, held until Close. On Windows the
// replacement cannot happen: a directory held open cannot be renamed, and
// the test checks that refusal instead.
func TestOpenDirVersionHoldsItsDirectory(t *testing.T) {
	ctx := context.Background()
	dir := writeDataset(t, s3Spec(), s3Rows(10))
	later := writeVersion(t, dir, digest(readFile(t, filepath.Join(dir, seekparquet.ManifestName))), "2026-11-30T10:00:00Z")
	moved := 0
	afterInitial = func() {
		moved++
		err := os.Rename(dir, dir+".moved")
		if runtime.GOOS == "windows" {
			if err == nil {
				t.Error("Windows renamed a directory OpenDirVersion holds open")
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

	d, err := OpenDirVersion(ctx, dir, later, seekparquet.OpenOptions{})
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

// writeVersion writes a later version of the dataset in dir: manifest.json
// with initial as its initial_manifest_sha256 and publishedAt as its
// published_at, at manifests/<digest>.json, and returns its digest.
func writeVersion(t *testing.T, dir, initial, publishedAt string) string {
	t.Helper()
	m, err := seekparquet.ParseManifest(readFile(t, filepath.Join(dir, seekparquet.ManifestName)), seekparquet.Limits{})
	if err != nil {
		t.Fatal(err)
	}
	var ext map[string]map[string]any
	if err := json.Unmarshal(m.Extensions, &ext); err != nil {
		t.Fatal(err)
	}
	ext[Extension]["initial_manifest_sha256"] = initial
	ext[Extension]["published_at"] = publishedAt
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
	if err := os.WriteFile(filepath.Join(dir, "manifests", digest(b)+".json"), b, 0o644); err != nil {
		t.Fatal(err)
	}
	return digest(b)
}

func readFile(t *testing.T, path string) []byte {
	t.Helper()
	b, err := os.ReadFile(path)
	if err != nil {
		t.Fatal(err)
	}
	return b
}
