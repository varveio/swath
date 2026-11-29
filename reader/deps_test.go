// Copyright 2026 Varve Systems Ltd
// SPDX-License-Identifier: Apache-2.0

package reader

import (
	"os/exec"
	"strings"
	"testing"
)

// TestNoCloudSDK: the packages under reader/ (their tests included) link
// no cloud SDK and no other package of this module, so a program that
// imports them builds none of the lister, whose module they share. The
// module's own graph does name the SDKs, for the lister; what a program
// that imports the reader builds is this list.
func TestNoCloudSDK(t *testing.T) {
	const module = "github.com/varveio/swath"
	args := []string{"list", "-deps", "-test", "-f", "{{.ImportPath}} {{with .Module}}{{.Path}}{{end}}", "./..."}
	out, err := exec.Command("go", args...).Output()
	if err != nil {
		t.Fatalf("go %s: %v", strings.Join(args, " "), err)
	}
	seen := false
	for line := range strings.Lines(string(out)) {
		f := strings.Fields(line) // "path [path.test] module" is path built for a test
		if len(f) == 0 {
			continue
		}
		path, mod := f[0], f[len(f)-1]
		if len(f) == 1 {
			mod = "" // the standard library
		}
		seen = seen || strings.HasPrefix(path, module+"/reader")
		m := strings.ToLower(mod)
		if strings.Contains(m, "aws") || strings.Contains(m, "cloud.google.com") || strings.Contains(m, "azure") {
			t.Errorf("reader links %s (module %s)", path, mod)
		}
		if mod == module && path != module+"/reader" && !strings.HasPrefix(path, module+"/reader/") && !strings.HasPrefix(path, module+"/reader.") && !strings.HasPrefix(path, module+"/reader_") {
			t.Errorf("reader links %s, a package of the module outside reader/", path)
		}
	}
	if !seen {
		t.Fatalf("go %s listed no package of %s/reader", strings.Join(args, " "), module)
	}
}

// TestNoParquetGoImport: the package's own code (its tests aside) does not
// import parquet-go, nor does the inventory view's: they read values and
// schemas through SeekParquet's own types, so parquet-go is no part of
// this module's API.
func TestNoParquetGoImport(t *testing.T) {
	out, err := exec.Command("go", "list", "-f", `{{join .Imports "\n"}}`, ".", "./view").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	for line := range strings.Lines(string(out)) {
		if strings.HasPrefix(line, "github.com/parquet-go/") {
			t.Errorf("imports %s", strings.TrimSpace(line))
		}
	}
}

// TestDuImportsListingOnly: package du, its tests included, imports
// nothing but package listing and the standard library, so a program that
// sums with it links no reader, SeekParquet or Parquet code.
func TestDuImportsListingOnly(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "-test", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "./du").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	for line := range strings.Lines(string(out)) {
		path, _, _ := strings.Cut(strings.TrimSpace(line), " ") // "du [du.test]" is du built for its tests
		switch path {
		case "", "github.com/varveio/swath/reader/du", "github.com/varveio/swath/reader/du.test", "github.com/varveio/swath/reader/listing":
		default:
			t.Errorf("du links %s", path)
		}
	}
}

// TestTreeImports: package tree, its tests included, imports nothing but
// golang.org/x/text's width tables and the standard library, so a program
// that draws the view links no reader, SeekParquet or Parquet code.
func TestTreeImports(t *testing.T) {
	out, err := exec.Command("go", "list", "-deps", "-test", "-f", "{{if not .Standard}}{{.ImportPath}}{{end}}", "./du/tree").Output()
	if err != nil {
		t.Fatalf("go list: %v", err)
	}
	for line := range strings.Lines(string(out)) {
		path, _, _ := strings.Cut(strings.TrimSpace(line), " ") // "tree [tree.test]" is tree built for its tests
		switch path {
		case "", "github.com/varveio/swath/reader/du/tree", "github.com/varveio/swath/reader/du/tree_test", "github.com/varveio/swath/reader/du/tree.test",
			"golang.org/x/text/width", "golang.org/x/text/transform":
		default:
			t.Errorf("tree links %s", path)
		}
	}
}
