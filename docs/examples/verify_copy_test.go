// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

//go:build linux

package examples

import (
	"crypto/sha256"
	"fmt"
	"io"
	"os"
	"os/exec"
	"path/filepath"
	"slices"
	"strings"
	"testing"

	seekparquet "github.com/varveio/seekparquet/go"

	"github.com/varveio/swath/command"
	"github.com/varveio/swath/docs"
	"github.com/varveio/swath/docs/internal/manual"
	"github.com/varveio/swath/reader"
	"github.com/varveio/swath/refresh"
	"github.com/varveio/swath/source/local"
)

// Exercise both steps of the page as a single Bash script, including an
// actual refresh that splits a physical file around the replacement.
func TestDocsVerifySelectedCopy(t *testing.T) {
	body := read(t, docs.Path(t, "guide/verify-a-copy.md"))
	_, fences, err := manual.Markdown(body)
	if err != nil {
		t.Fatal(err)
	}
	var script string
	for _, f := range fences {
		if f.Marker == "select" || f.Marker == "parts" {
			script += f.Body
		}
	}
	work := t.TempDir()
	tree := filepath.Join(work, "media")
	original := filepath.Join(work, "media-inventory")
	if err := os.MkdirAll(filepath.Join(tree, "f"), 0700); err != nil {
		t.Fatal(err)
	}
	for _, name := range []string{"a", "f/old", "z"} {
		if err := os.WriteFile(filepath.Join(tree, name), []byte(name), 0600); err != nil {
			t.Fatal(err)
		}
	}
	list := func(source, dst string) {
		t.Helper()
		_, err := command.List(t.Context(), command.ListOptions{Source: source, Output: dst, Stdout: io.Discard, Stderr: io.Discard})
		if err != nil {
			t.Fatal(err)
		}
	}
	list(tree, original)
	initial := fmt.Sprintf("%x", sha256.Sum256([]byte(read(t, filepath.Join(original, "manifest.json")))))
	if err := os.Rename(filepath.Join(tree, "f/old"), filepath.Join(tree, "f/new")); err != nil {
		t.Fatal(err)
	}
	handle, err := os.Open(tree)
	if err != nil {
		t.Fatal(err)
	}
	defer handle.Close()
	src, err := local.Open(handle)
	if err != nil {
		t.Fatal(err)
	}
	defer src.Close()
	r, err := refresh.Prepare(t.Context(), refresh.Request{Source: src, DatasetDir: original, BaseManifestSHA256: initial, Prefix: []byte("f/")})
	if err != nil {
		t.Fatal(err)
	}
	if err := refresh.SetCurrent(t.Context(), original, r.ManifestSHA256, ""); err != nil {
		t.Fatal(err)
	}
	ds, err := reader.OpenDir(t.Context(), original, seekparquet.OpenOptions{})
	if err != nil {
		t.Fatal(err)
	}
	parts := ds.Metadata().Manifest.Parts
	ds.Close()
	if len(parts) < 3 || !parts[0].Sliced() || !parts[len(parts)-1].Sliced() || parts[0].File.Path != parts[len(parts)-1].File.Path {
		t.Fatalf("expected two slices of the same file around a patch, got %+v", parts)
	}
	selected := "manifests/" + r.ManifestSHA256 + ".json"
	var paths []string
	for _, p := range parts {
		paths = append(paths, p.File.Path)
	}
	slices.Sort(paths)
	wantSelected := selected + ": OK\n" + strings.Join(slices.Compact(paths), ": OK\n") + ": OK\n"
	check := func(t *testing.T, dir, setup string, wantCode int, wantOutput string) {
		t.Helper()
		if err := os.CopyFS(filepath.Join(dir, "media-copy"), os.DirFS(filepath.Join(dir, "media-inventory"))); err != nil {
			t.Fatal(err)
		}
		cmd := exec.CommandContext(t.Context(), "bash", "-ec", setup+"\n"+script)
		cmd.Dir = dir
		cmd.Env = append(os.Environ(), "LC_ALL=C")
		output, err := cmd.CombinedOutput()
		if cmd.ProcessState == nil || cmd.ProcessState.ExitCode() != wantCode {
			t.Fatalf("expected exit %d, got %v: %s", wantCode, err, output)
		}
		if wantCode == 0 && string(output) != wantOutput {
			t.Errorf("copy check output %q, want %q", output, wantOutput)
		}
		if wantCode != 0 && wantOutput != "" && !slices.Contains(strings.Split(string(output), "\n"), wantOutput) {
			t.Errorf("copy check output %q lacks line %q", output, wantOutput)
		}
	}
	for _, tc := range []struct {
		name, change, output string
		status               int
	}{
		{"selected with stray part", "cp media-copy/data/part-00000.parquet media-copy/data/stray.parquet", wantSelected, 0},
		{"lost pointer", "rm media-copy/CURRENT", "", 1},
		{"malformed pointers", "printf '\\n' >> media-inventory/CURRENT; cp media-inventory/CURRENT media-copy/CURRENT", "", 1},
		{"missing snapshot", "rm media-copy/" + selected, "", 2},
		{"wrong digest", "printf ' ' >> media-inventory/" + selected + "; cp media-inventory/" + selected + " media-copy/" + selected, selected + ": FAILED", 1},
		{"damaged patch", "printf x >> media-copy/" + parts[1].File.Path, parts[1].File.Path + ": FAILED", 1},
	} {
		t.Run(tc.name, func(t *testing.T) {
			dir := t.TempDir()
			if err := os.CopyFS(filepath.Join(dir, "media-inventory"), os.DirFS(original)); err != nil {
				t.Fatal(err)
			}
			check(t, dir, tc.change, tc.status, tc.output)
		})
	}
	t.Run("empty", func(t *testing.T) {
		dir := t.TempDir()
		list(t.TempDir(), filepath.Join(dir, "media-inventory"))
		check(t, dir, "", 0, "0 parts to verify\n")
	})
}
